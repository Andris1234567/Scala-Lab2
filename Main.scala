
//> using javaOpt "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
//> using javaOpt "-Dfile.encoding=UTF-8"
//> using scala "2.12.20"
//> using dep "org.apache.spark::spark-sql:3.5.3"
//> using jvm "17"
//> using javaOpt "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object Main {

  def main(args: Array[String]): Unit = {

    // Spark sesijas izveidošana
    val spark = SparkSession.builder()
      .appName("Scala Laboratory Work 2 - Variant 1")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    spark.conf.set("spark.sql.ansi.enabled", "false")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

    try {

      // =====================================
      // 1. uzdevums - Datu kopa
      // =====================================

      val filePath = "istanbul_stock_exchange.csv"

      println("\n1. uzdevums - Datu kopa")
      println("Faila nosaukums: " + filePath)


      // =====================================
      // 2. uzdevums - Datu nolasīšana
      // =====================================

      println("\n2. uzdevums - Datu nolasīšana")

      val df = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(filePath)

      df.printSchema()

      println("Rindu skaits: " + df.count())
      println("Kolonnu skaits: " + df.columns.length)


      // =====================================
      // 3. uzdevums - Datu rāmja galvene
      // =====================================

      println("\n3. uzdevums - Datu rāmja galvene")

      println(df.columns.mkString(" | "))


      // =====================================
      // 4. uzdevums - Pirmās 5 rindas
      // =====================================

      println("\n4. uzdevums - Pirmās 5 rindas")

      df.show(5, false)


      // =====================================
      // 5. uzdevums - Kārtošana pēc datuma
      // =====================================

      println("\n5. uzdevums - Kārtošana pēc datuma")

      val dfDate = df.withColumn(
        "date",
        coalesce(
          to_date(col("date"), "yyyy-MM-dd"),
          to_date(col("date"), "dd-MMM-yy"),
          to_date(col("date"), "M/d/yyyy"),
          to_date(col("date"), "d-MMM-yy")
        )
      )

      val invalidDates = dfDate
        .filter(col("date").isNull)
        .count()

      require(
        invalidDates == 0,
        "Pārbaudiet CSV faila datuma formātu!"
      )

      val dfSortedDate = dfDate
        .orderBy(desc("date"))

      dfSortedDate.show(10, false)


      // =====================================
      // 6. uzdevums - EM kolonnas noņemšana
      // =====================================

      println("\n6. uzdevums - EM kolonnas noņemšana")

      val dfWithoutEM = dfSortedDate.drop("EM")

      dfWithoutEM.show(5, false)

      println("Kolonnas pēc EM noņemšanas:")
      println(dfWithoutEM.columns.mkString(" | "))


      // =====================================
      // 7. uzdevums - Kārtošana pēc NIKKEI
      // =====================================

      println("\n7. uzdevums - Kārtošana pēc NIKKEI")

      val dfSortedNikkei = dfWithoutEM
        .orderBy(col("NIKKEI").desc)

      dfSortedNikkei.show(10, false)


      // =====================================
      // 8. uzdevums - Vidējās vērtības kolonna
      // =====================================

      println("\n8. uzdevums - DAX un FTSE vidējā vērtība")

      val dfWithAverage = dfSortedNikkei.withColumn(
        "DAX_FTSE_AVG",
        (col("DAX") + col("FTSE")) / 2.0
      )

      dfWithAverage.show(10, false)


      // =====================================
      // 9. uzdevums - Maksimālās vērtības funkcija
      // =====================================

      println("\n9. uzdevums - Kolonnas lielākā vērtība")

      def getMaxValue(columnNumber: Int): Any = {

        require(
          columnNumber >= 1 &&
          columnNumber <= dfWithAverage.columns.length,
          "Nepareizs kolonnas numurs!"
        )

        val columnName =
          dfWithAverage.columns(columnNumber - 1)

        val result = dfWithAverage
          .agg(max(col(columnName)))
          .first()
          .get(0)

        result
      }

      println("NIKKEI MAX: " + getMaxValue(7))
      println("DAX MAX: " + getMaxValue(5))
      println("FTSE MAX: " + getMaxValue(6))

// =====================================
// 10. uzdevums - Saglabāšana CSV formātā
// =====================================

println("\n10. uzdevums - Datu saglabāšana")

val outputPath = java.nio.file.Paths.get("result.csv")

val writer = java.nio.file.Files.newBufferedWriter(
  outputPath,
  java.nio.charset.StandardCharsets.UTF_8
)

def csvValue(value: Any): String = {
  if (value == null) ""
  else "\"" + value.toString.replace("\"", "\"\"") + "\""
}

try {

  // Saglabā kolonnu nosaukumus
  writer.write(
    dfWithAverage.columns.map(csvValue).mkString(",")
  )
  writer.newLine()

  // Saglabā visas datu rindas
  val rows = dfWithAverage.toLocalIterator()

  while (rows.hasNext) {
    val row = rows.next()
    writer.write(
      row.toSeq.map(csvValue).mkString(",")
    )
    writer.newLine()
  }

} finally {
  writer.close()
}

println("Dati veiksmīgi saglabāti failā result.csv!")
println("Faila atrašanās vieta: " + outputPath.toAbsolutePath)

    } finally {

      // Spark sesijas aizvēršana
      spark.stop()

    }
  }
}
