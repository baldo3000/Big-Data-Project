import scala.util.Try

case class Flight(
                   year: Int,
                   month: String,
                   dayofMonth: String,
                   dayOfWeek: String,
                   depTime: String,
                   crsDepTime: String,
                   arrTime: String,
                   crsArrTime: String,
                   uniqueCarrier: String,
                   flightNum: String,
                   tailNum: String,
                   actualElapsedTime: String,
                   crsElapsedTime: String,
                   airTime: Int,
                   arrDelay: String,
                   depDelay: String,
                   origin: String,
                   dest: String,
                   distance: Int,
                   taxiIn: String,
                   taxiOut: String,
                   cancelled: String,
                   cancellationCode: String,
                   diverted: String,
                   carrierDelay: String,
                   weatherDelay: String,
                   nasDelay: String,
                   securityDelay: String,
                   lateAircraftDelay: String
                 )

case class Plane(tailNum: String, manufacturer: String, model: String)

object FlightPlaneParser extends Serializable {

  val NUM_FIELDS = 29
  val YEAR_INDEX = 0
  val TAIL_NUM_INDEX = 10
  val AIR_TIME_INDEX = 13
  val DISTANCE_INDEX = 18

  // Year,Month,DayofMonth,DayOfWeek,DepTime,CRSDepTime,ArrTime,CRSArrTime,UniqueCarrier,FlightNum,TailNum,ActualElapsedTime,CRSElapsedTime,AirTime,ArrDelay,DepDelay,Origin,Dest,Distance,TaxiIn,TaxiOut,Cancelled,CancellationCode,Diverted,CarrierDelay,WeatherDelay,NASDelay,SecurityDelay,LateAircraftDelay
  // 1995,1,6,5,657,645,952,937,UA,482,N7298U,115,112,83,15,12,ORD,PHL,678,7,25,0,NA,0,NA,NA,NA,NA,NA
  val parseFlight: String => Option[Flight] = (line: String) => {
    val fields = line.split(",", -1)
    if (fields.length != NUM_FIELDS) {
      None
    } else {
      val tailNum = fields(TAIL_NUM_INDEX)
      if (tailNum.startsWith("UNKNOW") || tailNum.startsWith("NA") || tailNum == "TailNum") {
        None
      } else {
        Try {
          Flight(
            year = fields(YEAR_INDEX).toInt,
            month = fields(1),
            dayofMonth = fields(2),
            dayOfWeek = fields(3),
            depTime = fields(4),
            crsDepTime = fields(5),
            arrTime = fields(6),
            crsArrTime = fields(7),
            uniqueCarrier = fields(8),
            flightNum = fields(9),
            tailNum = tailNum,
            actualElapsedTime = fields(11),
            crsElapsedTime = fields(12),
            airTime = fields(AIR_TIME_INDEX).toInt,
            arrDelay = fields(14),
            depDelay = fields(15),
            origin = fields(16),
            dest = fields(17),
            distance = fields(DISTANCE_INDEX).toInt,
            taxiIn = fields(19),
            taxiOut = fields(20),
            cancelled = fields(21),
            cancellationCode = fields(22),
            diverted = fields(23),
            carrierDelay = fields(24),
            weatherDelay = fields(25),
            nasDelay = fields(26),
            securityDelay = fields(27),
            lateAircraftDelay = fields(28)
          )
        }.toOption
      }
    }
  }

  val parsePlane: String => Option[Plane] = (line: String) => {
    val fields = line.split(",", -1)
    if (fields.length != 3) {
      None
    } else {
      val Array(tailNum, manufacturer, model) = fields
      if (tailNum == "tailNum" || tailNum.isEmpty || model.isEmpty) {
        None
      } else {
        Some(Plane(tailNum, manufacturer, model))
      }
    }
  }
}