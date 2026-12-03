import org.apache.spark.SparkConf
import org.apache.spark.sql.{SaveMode, SparkSession}
import org.apache.spark.storage.StorageLevel
import utils.Commons

object Job {
  val path_to_datasets = "/datasets/"

  private val path_dt_flights = path_to_datasets + "flights/"
  private val path_dt_planes = path_to_datasets + "planes.csv"

  private val path_output_avgAvgSpeed_unoptimized = "/output/avgAvgSpeed_unoptimized/"
  private val path_output_avgAvgSpeed_optimized = "/output/avgAvgSpeed_optimized/"

  def main(args: Array[String]): Unit = {
    // Create a SparkConf object; the configuration settings you put here will override those given in the spark-submit
    val sparkConf = new SparkConf()
      .setAppName("BigData project Job")
    //      .set("spark.executor.memory", "4g")
    //      .set("spark.executor.cores", "4")
    //      .set("spark.executor.instances", "2")
    val spark = SparkSession.builder().config(sparkConf).getOrCreate()

    val sqlContext = spark.sqlContext // needed to save as CSV
    import sqlContext.implicits._

    if (args.length < 2) {
      println("The first parameter should indicate the deployment mode (\"local\", \"remote\", or \"sharedRemote\")")
      println("The second parameter should indicate the job: "
        + "1 for the non-optimized version, "
        + "2 for broadcast joins only, "
        + "3 for pre-aggregation only, "
        + "4 for caching only, "
        + "5 for all optimizations")
      return
    }

    val deploymentMode = args(0)
    Commons.initializeSparkContext(deploymentMode, spark.sparkContext)
    var writeMode = deploymentMode
    if (deploymentMode == "sharedRemote") {
      writeMode = "remote"
    }
    val job = args(1)

    // Initialize input

    // (tailnum, (year, airtime, distance))
    val rddFlights = spark.sparkContext.
      textFile(Commons.getDatasetPath(deploymentMode, path_dt_flights)).
      flatMap(FlightPlaneParser.parseFlight).
      map(x => (x.tailNum, (x.year, x.airTime, x.distance)))
    // (tailnum, model)
    val rddPlanes = spark.sparkContext.
      textFile(Commons.getDatasetPath(deploymentMode, path_dt_planes)).
      flatMap(FlightPlaneParser.parsePlane).
      map(x => (x.tailNum, x.model))

    if (job == "1") { // Non-optimized version
      // (tailNum, (year, airTime, distance, model))
      val rddFlightsExtended = rddFlights.
        join(rddPlanes).
        mapValues { case ((year, airTime, distance), model) =>
          (year, airTime, distance, model)
        }

      // (model, avgSpeed)
      val rddModelSpeed = rddFlightsExtended.
        map { case (_, (_, airTime, distance, model)) =>
          (model, (airTime, distance))
        }.
        reduceByKey { (left: (Int, Int), right: (Int, Int)) =>
          (left._1 + right._1, left._2 + right._2)
        }.
        mapValues { case (airTime, distance) =>
          distance * 1.60934 / airTime * 60
        }

      // Average the model-level speed for each year.
      // (year, avgAvgSpeed)
      val result = rddFlightsExtended.
        map { case (_, (year, _, _, model)) => (model, year) }.
        join(rddModelSpeed).
        map { case (_, (year, avgSpeed)) => (year, (avgSpeed, 1)) }.
        reduceByKey({ (a, b) => (a._1 + b._1, a._2 + b._2) }).
        mapValues { case (speedSum, flights) => speedSum / flights }

      // (year, avgAvgSpeed)
      result.
        coalesce(1).
        toDF("year", "avgAvgSpeed").
        write.format("csv").mode(SaveMode.Overwrite).option("header", "true").
        save(Commons.getDatasetPath(writeMode, path_output_avgAvgSpeed_unoptimized))
    }
    else if (job == "2") { // Broadcast joins only
      val planes = spark.sparkContext.broadcast(rddPlanes.collectAsMap())

      // (tailNum, (year, airTime, distance, model))
      val rddFlightsExtended = rddFlights.
        flatMap { case (tailNum, (year, airTime, distance)) =>
          planes.value.get(tailNum).map(model => (tailNum, (year, airTime, distance, model)))
        }

      // (model, avgSpeed)
      val rddModelSpeed = rddFlightsExtended.
        map { case (_, (_, airTime, distance, model)) =>
          (model, (airTime, distance))
        }.
        reduceByKey { (left: (Int, Int), right: (Int, Int)) =>
          (left._1 + right._1, left._2 + right._2)
        }.
        mapValues { case (airTime, distance) =>
          distance * 1.60934 / airTime * 60
        }
      val modelSpeed = spark.sparkContext.broadcast(rddModelSpeed.collectAsMap())

      // Average the model-level speed for each year.
      // (year, avgAvgSpeed)
      val result = rddFlightsExtended.
        map { case (_, (year, _, _, model)) =>
          (year, (modelSpeed.value(model), 1L))
        }.
        reduceByKey({ (a, b) => (a._1 + b._1, a._2 + b._2) }).
        mapValues { case (speedSum, flights) => speedSum / flights }

      // (year, avgAvgSpeed)
      result.
        coalesce(1).
        toDF("year", "avgAvgSpeed").
        write.format("csv").mode(SaveMode.Overwrite).option("header", "true").
        save(Commons.getDatasetPath(writeMode, path_output_avgAvgSpeed_optimized + "2"))
    }
    else if (job == "3") { // Pre-aggregation only
      // (tailNum, (year, airTime, distance, model))
      val rddFlightsExtended = rddFlights.
        join(rddPlanes).
        mapValues { case ((year, airTime, distance), model) =>
          (year, airTime, distance, model)
        }

      // ((model, year), (flights, airTimeSum, distanceSum))
      val rddModelYear = rddFlightsExtended.
        map { case (_, (year, airTime, distance, model)) =>
          ((model, year), (1L, airTime.toLong, distance.toLong))
        }.
        reduceByKey { (left, right) =>
          (left._1 + right._1, left._2 + right._2, left._3 + right._3)
        }

      // (model, avgSpeed), computed from model-level totals.
      val rddModelSpeed = rddModelYear.
        map { case ((model, _), (_, airTime, distance)) =>
          (model, (airTime, distance))
        }.
        reduceByKey { (left, right) =>
          (left._1 + right._1, left._2 + right._2)
        }.
        mapValues { case (airTime, distance) =>
          distance * 1.60934 / airTime * 60
        }

      // Average model-level speeds for each year, weighted by flight count.
      // (year, avgAvgSpeed)
      val result = rddModelYear.
        map { case ((model, year), (flights, _, _)) => (model, (year, flights)) }.
        join(rddModelSpeed).
        map { case (_, ((year, flights), avgSpeed)) =>
          (year, (avgSpeed * flights, flights))
        }.
        reduceByKey({ (a, b) => (a._1 + b._1, a._2 + b._2) }).
        mapValues { case (speedSum, flights) => speedSum / flights }

      // (year, avgAvgSpeed)
      result.
        coalesce(1).
        toDF("year", "avgAvgSpeed").
        write.format("csv").mode(SaveMode.Overwrite).option("header", "true").
        save(Commons.getDatasetPath(writeMode, path_output_avgAvgSpeed_optimized + "3"))
    }
    else if (job == "4") { // Caching only
      // (tailNum, (year, airTime, distance, model))
      val rddFlightsExtended = rddFlights.
        join(rddPlanes).
        mapValues { case ((year, airTime, distance), model) =>
          (year, airTime, distance, model)
        }.
        persist(StorageLevel.MEMORY_ONLY)

      // (model, avgSpeed)
      val rddModelSpeed = rddFlightsExtended.
        map { case (_, (_, airTime, distance, model)) =>
          (model, (airTime, distance))
        }.
        reduceByKey { (left: (Int, Int), right: (Int, Int)) =>
          (left._1 + right._1, left._2 + right._2)
        }.
        mapValues { case (airTime, distance) =>
          distance * 1.60934 / airTime * 60
        }

      // Average the model-level speed for each year.
      // (year, avgAvgSpeed)
      val result = rddFlightsExtended.
        map { case (_, (year, _, _, model)) => (model, year) }.
        join(rddModelSpeed).
        map { case (_, (year, avgSpeed)) => (year, (avgSpeed, 1L)) }.
        reduceByKey({ (a, b) => (a._1 + b._1, a._2 + b._2) }).
        mapValues { case (speedSum, flights) => speedSum / flights }

      // (year, avgAvgSpeed)
      result.
        coalesce(1).
        toDF("year", "avgAvgSpeed").
        write.format("csv").mode(SaveMode.Overwrite).option("header", "true").
        save(Commons.getDatasetPath(writeMode, path_output_avgAvgSpeed_optimized + "4"))
    }
    else if (job == "5") { // All optimizations
      val planes = spark.sparkContext.broadcast(rddPlanes.collectAsMap())

      // ((model, year), (flights, airTimeSum, distanceSum)) -- at most models × years rows
      val rddModelYear = rddFlights.
        flatMap { case (tailNum, (year, airTime, distance)) =>
          planes.value.get(tailNum).map(model => ((model, year), (1L, airTime.toLong, distance.toLong)))
        }.
        reduceByKey({ (a, b) => (a._1 + b._1, a._2 + b._2, a._3 + b._3) }).
        cache()

      // model -> avg speed: tiny, so collect and broadcast it
      val modelSpeed = spark.sparkContext.broadcast(
        rddModelYear.
          map { case ((model, _), (_, airTime, distance)) => (model, (airTime, distance)) }.
          reduceByKey { (a, b) => (a._1 + b._1, a._2 + b._2) }.
          mapValues { case (airTime, distance) => distance * 1.60934 / airTime * 60 }.
          collectAsMap())

      val result = rddModelYear.
        map { case ((model, year), (flights, _, _)) => (year, (modelSpeed.value(model) * flights, flights)) }.
        reduceByKey({ (a, b) => (a._1 + b._1, a._2 + b._2) }).
        mapValues { case (speedSum, flights) => speedSum / flights }

      // (year, avgAvgSpeed)
      result.
        coalesce(1).
        toDF("year", "avgAvgSpeed").
        write.format("csv").mode(SaveMode.Overwrite).option("header", "true").
        save(Commons.getDatasetPath(writeMode, path_output_avgAvgSpeed_optimized + "5"))
    }
    else {
      println("Wrong job number")
    }

  }
}
