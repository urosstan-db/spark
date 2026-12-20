/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql

import java.util.Collections

import org.apache.spark.{SparkException, SparkIllegalArgumentException}
import org.apache.spark.sql.api.java.UDF1
import org.apache.spark.sql.catalyst.analysis.CreateTableValidation
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.logical.{AddColumns, CreateTable, CreateTableAsSelect, LocalRelation, LogicalPlan, ReplaceColumns, ReplaceTableAsSelect}
import org.apache.spark.sql.connector.ReportingInMemoryTableCatalog
import org.apache.spark.sql.connector.catalog.{Identifier, InMemoryTableCatalog, TableCatalog, TableChange}
import org.apache.spark.sql.errors.QueryErrorsBase
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.command.SaveAsV1TableCommand
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions.{lit, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.util.Utils

class VectorDataTypeSuite extends QueryTest with SharedSparkSession with QueryErrorsBase {
  import testImplicits._

  private def checkVectorDisabled(f: => Any): Unit = {
    checkError(
      exception = intercept[SparkException](f),
      condition = "FEATURE_NOT_ENABLED",
      sqlState = Some("56038"),
      parameters = Map(
        "featureName" -> "VECTOR data type",
        "configKey" -> SQLConf.VECTOR_TYPE_ENABLED.key,
        "configValue" -> "true"))
  }

  private val partitionError = "INVALID_PARTITION_COLUMN_DATA_TYPE"
  private val bucketError = "INVALID_BUCKET_COLUMN_DATA_TYPE"
  private val rangeError = "INVALID_RANGE_DISTRIBUTION_COLUMN_DATA_TYPE"

  private def checkLayoutError(condition: String)(body: => Any): Unit = {
    checkError(
      exception = intercept[AnalysisException](body),
      condition = condition,
      parameters = Map("type" -> toSQLType(VectorDataType(FloatType, 3))))
  }

  private def runWithVectorQuery(command: LogicalPlan): Unit = {
    val query = LocalRelation(new StructType().add("id", IntegerType)
      .add("v", VectorDataType(FloatType, 3)))
    val plan = command match {
      case save: SaveAsV1TableCommand => save.copy(query = query)
      case create: CreateTableAsSelect => create.copy(query = query)
      case replace: ReplaceTableAsSelect => replace.copy(query = query)
    }
    spark.sessionState.executePlan(plan).assertCommandExecuted()
  }

  private def withLayoutCatalog(body: => Unit): Unit = {
    withSQLConf(
        SQLConf.VECTOR_TYPE_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false",
        "spark.sql.catalog.layout" -> classOf[ReportingInMemoryTableCatalog].getName) {
      withTable("layout.points")(body)
    }
  }

  test("V1 table partition and bucket columns cannot be VECTOR") {
    withSQLConf(
        SQLConf.VECTOR_TYPE_ENABLED.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      withTable("points") {
        val create = "CREATE TABLE points (id INT, v VECTOR(3, FLOAT)) USING parquet"
        checkLayoutError(partitionError)(sql(s"$create PARTITIONED BY (v)"))
        checkLayoutError(bucketError)(sql(s"$create CLUSTERED BY (v) INTO 4 BUCKETS"))
        val query = "SELECT 1 AS id, CAST(NULL AS VECTOR(3, FLOAT)) AS v"
        checkLayoutError(bucketError) {
          sql(s"CREATE TABLE points USING parquet CLUSTERED BY (v) INTO 4 BUCKETS AS $query")
        }
        val save = spark.range(1).write.format("parquet").bucketBy(4, "v")
        checkLayoutError(bucketError)(runWithVectorQuery(save.saveAsTableCommand("points")))
        val ordinary = spark.sessionState.sqlParser.parsePlan(
          s"$create CLUSTERED BY (id) INTO 4 BUCKETS")
        assert(spark.sessionState.executePlan(ordinary).analyzed.resolved)
      }
    }
  }

  test("V2 table layouts reject resolved VECTOR keys, not bucket sort columns") {
    withLayoutCatalog {
      val columns = "(id INT, v VECTOR(3, FLOAT), s STRUCT<k: INT, v: VECTOR(3, FLOAT)>)"
      Seq("CREATE", "REPLACE").foreach { op =>
        val stmt = s"$op TABLE layout.points $columns USING foo"
        checkLayoutError(partitionError)(sql(s"$stmt PARTITIONED BY (S.V)"))
        checkLayoutError(partitionError)(sql(s"$stmt PARTITIONED BY (identity(v))"))
        checkLayoutError(bucketError)(sql(s"$stmt PARTITIONED BY (bucket(4, id, S.V))"))
        checkLayoutError(bucketError) {
          sql(s"$stmt CLUSTERED BY (v) SORTED BY (id) INTO 4 BUCKETS")
        }
        checkLayoutError(rangeError)(sql(s"$stmt ORDERED BY (id, S.V DESC)"))
        checkLayoutError(rangeError) {
          sql(s"$op TABLE layout.points USING foo ORDERED BY (identity(v)) " +
            "AS SELECT CAST(NULL AS VECTOR(3, FLOAT)) AS v")
        }
      }
      sql(s"CREATE TABLE layout.points $columns USING foo PARTITIONED BY (s.k) " +
        "CLUSTERED BY (id) SORTED BY (v) INTO 4 BUCKETS LOCALLY ORDERED BY (s.v)")
    }
  }

  test("V2 VECTOR layout checks distinguish direct keys from other references") {
    withLayoutCatalog {
      val columns = "(id INT, v VECTOR(3, FLOAT), a ARRAY<FLOAT>, s STRUCT<v: VECTOR(3, FLOAT)>)"
      val create = s"CREATE TABLE layout.points $columns USING foo"
      Seq(
        "PARTITIONED BY (s) CLUSTERED BY (a) INTO 4 BUCKETS ORDERED BY (a)",
        "PARTITIONED BY (id) DISTRIBUTED BY PARTITION ORDERED BY (v)",
        "ORDERED BY (custom(v))"
      ).foreach { layout =>
        withTable("layout.points") {
          sql(s"$create $layout")
        }
      }
      val custom = spark.sessionState.sqlParser.parsePlan(s"$create PARTITIONED BY (custom(v))")
      assert(spark.sessionState.executePlan(custom).analyzed.resolved)
      sql(s"$create CLUSTER BY (s.v)")
      sql("ALTER TABLE layout.points CLUSTER BY (v)")
    }
  }

  test("VECTOR does not mask a catalog's lack of write ordering support") {
    withSQLConf(
        SQLConf.VECTOR_TYPE_ENABLED.key -> "true",
        "spark.sql.catalog.plain" -> classOf[InMemoryTableCatalog].getName) {
      checkError(
        exception = intercept[AnalysisException] {
          sql("CREATE TABLE plain.points (v VECTOR(3, FLOAT)) USING foo ORDERED BY v")
        },
        condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        parameters = Map(
          "tableName" -> "`plain`.`points`",
          "operation" -> "CREATE TABLE ... DISTRIBUTED BY/ORDERED BY/UNORDERED"))
    }
  }

  test("V2 writer plans reject VECTOR keys on create and replace without a row encoder") {
    withLayoutCatalog {
      val df = spark.range(1)
      val create = df.writeTo("layout.points").partitionedBy($"v").createCommand()
      val replace = df.writeTo("layout.points")
        .partitionedBy(functions.partitioning.bucket(4, $"v"))
      val save = df.write.bucketBy(4, "v").sortBy("id").saveAsTableCommand("layout.points")
      checkLayoutError(partitionError)(runWithVectorQuery(create))
      checkLayoutError(bucketError)(runWithVectorQuery(replace.replaceCommand(orCreate = false)))
      checkLayoutError(bucketError)(runWithVectorQuery(save))
    }
  }

  test("V2 ALTER TABLE cannot change a retained layout key to VECTOR") {
    withLayoutCatalog {
      val alter = "ALTER TABLE layout.points"
      val columns = "(id INT, s STRUCT<k: INT, v: VOID>)"
      sql(s"CREATE TABLE layout.points $columns USING foo " +
        "PARTITIONED BY (s.v) CLUSTERED BY (id) INTO 4 BUCKETS ORDERED BY (s.k)")
      checkLayoutError(partitionError)(sql(s"$alter ALTER COLUMN s.v TYPE VECTOR(3, FLOAT)"))
      checkLayoutError(bucketError) {
        sql(s"$alter REPLACE COLUMNS (id VECTOR(3, FLOAT), s STRUCT<k: INT, v: INT>)")
      }
      checkLayoutError(rangeError) {
        sql(s"$alter REPLACE COLUMNS (id INT, S STRUCT<K: VECTOR(3, FLOAT), v: INT>)")
      }
      val error = intercept[AnalysisException](sql(s"$alter ALTER COLUMN id TYPE VECTOR(3, FLOAT)"))
      assert(error.getCondition == "NOT_SUPPORTED_CHANGE_COLUMN")
      sql(s"$alter REPLACE COLUMNS (id INT, s STRUCT<k: INT, v: INT>, other VECTOR(3, FLOAT))")
      sql(s"$alter ADD COLUMN description STRING")
      sql(s"$alter ALTER COLUMN id TYPE BIGINT")
    }
  }

  test("V2 ALTER COLUMN does not revalidate a different key supplied by the catalog") {
    withLayoutCatalog {
      sql("CREATE TABLE layout.points (id VOID, v VOID) USING foo PARTITIONED BY (v)")
      val catalog = spark.sessionState.catalogManager.catalog("layout").asInstanceOf[TableCatalog]
      catalog.alterTable(Identifier.of(Array.empty, "points"),
        TableChange.updateColumnType(Array("v"), VectorDataType(FloatType, 3)))
      sql("ALTER TABLE layout.points ALTER COLUMN id TYPE VECTOR(3, FLOAT)")
    }
  }

  test("the disabled VECTOR gate preserves existing table layout errors") {
    withLayoutCatalog {
      val df = spark.range(1)
      withSQLConf(
          SQLConf.VECTOR_TYPE_ENABLED.key -> "false",
          SQLConf.DATA_FRAME_QUERY_CONTEXT_ENABLED.key -> "false",
          SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
        val error = intercept[ParseException] {
          sql("CREATE TABLE layout.points (id INT, v VECTOR(3, FLOAT)) PARTITIONED BY (v)")
        }
        assert(error.getCondition == "PARSE_SYNTAX_ERROR")
        val create = df.writeTo("layout.points").partitionedBy($"v").createCommand()
        checkVectorDisabled(runWithVectorQuery(create))
        withTable("points") {
          val bucketed = df.write.format("parquet").bucketBy(4, "v")
          checkVectorDisabled(runWithVectorQuery(bucketed.saveAsTableCommand("points")))
          val partitioned = df.write.format("parquet").partitionBy("v")
          checkLayoutError(partitionError) {
            runWithVectorQuery(partitioned.saveAsTableCommand("points"))
          }
        }
      }
    }
  }

  test("a cast checks a previously constructed VECTOR target, including inside a struct") {
    val vector = VectorDataType(FloatType, 3)
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      Seq(vector, new StructType().add("v", ArrayType(vector))).foreach { target =>
        checkVectorDisabled(spark.range(1).select(lit(null).cast(target)).queryExecution.analyzed)
      }
    }
  }

  test("a V1 file source checks a VECTOR in a user-supplied schema") {
    withSQLConf(
        SQLConf.VECTOR_TYPE_ENABLED.key -> "false",
        SQLConf.USE_V1_SOURCE_LIST.key -> "json") {
      val schema = new StructType().add("vectors", ArrayType(VectorDataType(FloatType, 3)))
      withTempDir { path =>
        checkVectorDisabled(spark.read.schema(schema).json(path.getPath).queryExecution.analyzed)
      }
    }
  }

  test("local rows cannot supply non-null VECTOR values, including in nested types") {
    val vector = VectorDataType(FloatType, 3)
    val value = Array(1f, 2f, 3f, 4f, 5f)
    def frame(dt: DataType, field: Any): DataFrame = {
      spark.createDataFrame(Collections.singletonList(Row(field)), new StructType().add("v", dt))
    }

    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      checkVectorDisabled(frame(vector, value))
    }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      Seq(
        vector -> value,
        ArrayType(vector) -> Seq(value),
        MapType(StringType, vector) -> Map("key" -> value),
        new StructType().add("nested", vector) -> Row(value)
      ).foreach { case (dt, field) =>
        checkError(
          exception = intercept[SparkIllegalArgumentException](frame(dt, field)),
          condition = "INVALID_EXTERNAL_VALUE",
          sqlState = "42K0N",
          parameters = Map(
            "other" -> value.toString,
            "otherClass" -> "float[]",
            "dataType" -> vector.sql))
      }
      val df = frame(vector, null)
      val rows = df.queryExecution.analyzed.asInstanceOf[LocalRelation].data
      assert(rows.size == 1 && rows.head.isNullAt(0))
      // Restore ConvertToLocalRelation so the cast runs locally, before an unsafe row is needed.
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> "") {
        checkAnswer(df.select($"v".cast(StringType)), Row(null))
      }
    }
  }

  test("an untyped UDF cannot pass a non-null VECTOR result through a cast to STRING") {
    def query(result: Array[Float]): DataFrame = {
      val asVector = udf(new UDF1[java.lang.Long, Array[Float]] {
        override def call(value: java.lang.Long): Array[Float] = result
      }, VectorDataType(FloatType, 3))
      spark.range(1).select(asVector($"id").cast(StringType))
    }

    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      val error = intercept[Exception](query(Array(1f, 2f, 3f)).collect())
      val cause = Utils.getRootCause(error).asInstanceOf[SparkIllegalArgumentException]
      assert(cause.getCondition == "INVALID_EXTERNAL_VALUE")
      checkAnswer(query(null), Row(null))
    }
  }

  test("an untyped UDF validates its declared VECTOR result when building the converter") {
    val asVector = udf(new UDF1[java.lang.Long, AnyRef] {
      override def call(value: java.lang.Long): AnyRef = null
    }, VectorDataType(FloatType, 4))
    def projection: DataFrame = spark.range(1).select(asVector($"id"))
    val analyzed = withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") { projection }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false",
        SQLConf.DATA_FRAME_QUERY_CONTEXT_ENABLED.key -> "false") {
      checkVectorDisabled(projection.queryExecution.analyzed)
      checkVectorDisabled(analyzed.semanticHash())
    }
  }

  test("typed CREATE and ALTER plans validate a nested VECTOR without reparsing the SQL") {
    val column = "embedding ARRAY<VECTOR(4, DOUBLE)>"
    val createSql = s"CREATE TABLE points ($column) USING parquet"
    val replaceSql = s"ALTER TABLE points REPLACE COLUMNS ($column)"
    val parser = spark.sessionState.sqlParser
    val (create, add, replace) = withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      (parser.parsePlan(createSql).asInstanceOf[CreateTable],
        parser.parsePlan(s"ALTER TABLE points ADD COLUMNS ($column)").asInstanceOf[AddColumns],
        parser.parsePlan(replaceSql).asInstanceOf[ReplaceColumns])
    }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      checkVectorDisabled(CreateTableValidation.validateV2CreateTablePlan(create,
        spark.sessionState.conf))
      checkVectorDisabled(AddColumns(add.table, add.columnsToAdd))
      checkVectorDisabled(ReplaceColumns(replace.table, replace.columnsToAdd))
    }
  }

  test("a projection analyzed with VECTOR enabled still runs after disabling it") {
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      val df = sql("SELECT id, CAST(NULL AS VECTOR(3, FLOAT)) AS v FROM range(1)")
      val ids = df.select("id")
      withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
        checkAnswer(ids, Row(0L))
      }
      ids.cache()
      try {
        val cached = df.select("id")
        withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
          assert(cached.queryExecution.withCachedData.isInstanceOf[InMemoryRelation])
          checkAnswer(cached, Row(0L))
        }
      } finally {
        ids.unpersist()
      }
    }
  }

  // VECTOR values cannot be created yet, so a CAST to VECTOR over streaming input fails in
  // analysis. These tests pin that error for a flat and a composed streaming query.
  Seq(
    "flat" -> "SELECT CAST(value AS VECTOR(3, FLOAT)) FROM stream_input",
    "composed" ->
      ("WITH s AS (SELECT CAST(value AS VECTOR(3, FLOAT)) AS v FROM stream_input) " +
        "SELECT s.v FROM s JOIN VALUES (1) AS d(k)")
  ).foreach { case (shape, query) =>
    test(s"a $shape streaming SQL CAST to VECTOR fails analysis while VECTOR is enabled") {
      withTempView("stream_input") {
        MemoryStream[Int](spark).toDF().createOrReplaceTempView("stream_input")
        withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
          val cast = "CAST(value AS VECTOR(3, FLOAT))"
          checkError(
            exception = intercept[AnalysisException] {
              sql(query)
            },
            condition = "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
            sqlState = "42K09",
            parameters = Map(
              // sqlExpr is Spark's SQL rendering of the resolved CAST (Cast.sql), which
              // equals the query text here only because the query writes the CAST in that form.
              "sqlExpr" -> ("\"" + cast + "\""),
              "srcType" -> toSQLType(IntegerType),
              "targetType" -> toSQLType(VectorDataType(FloatType, 3))),
            context = ExpectedContext(
              fragment = cast,
              start = query.indexOf(cast),
              stop = query.indexOf(cast) + cast.length - 1))
        }
      }
    }

    test(s"a $shape streaming SQL CAST to VECTOR is a syntax error while disabled") {
      withTempView("stream_input") {
        MemoryStream[Int](spark).toDF().createOrReplaceTempView("stream_input")
        withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
          val error = intercept[ParseException](sql(query))
          assert(error.getCondition == "PARSE_SYNTAX_ERROR")
          assert(error.getSqlState == "42601")
        }
      }
    }
  }
}
