package com.scheduler.http

import akka.actor.{ActorRef, ActorSystem}
import akka.http.scaladsl.Http
import akka.http.scaladsl.model._
import akka.http.scaladsl.model.ws.{Message, TextMessage}
import akka.http.scaladsl.server.Directives._
import akka.http.scaladsl.server.Route
import akka.pattern.ask
import akka.stream.scaladsl.{Flow, Sink, Source}
import akka.stream.{ActorMaterializer, Materializer}
import akka.util.Timeout
import com.scheduler.protocol._
import spray.json._

import java.nio.file.Paths
import scala.concurrent.duration._
import scala.concurrent.ExecutionContextExecutor

trait JsonProtocols extends DefaultJsonProtocol {
  implicit val taskFormat: RootJsonFormat[Task] = jsonFormat9(Task)
  implicit val taskRequestFormat: RootJsonFormat[TaskRequest] = jsonFormat3(TaskRequest)
  implicit val taskResultFormat: RootJsonFormat[TaskResult] = jsonFormat3(TaskResult)
  implicit val taskLogEntryFormat: RootJsonFormat[TaskLogEntry] = jsonFormat3(TaskLogEntry)
}

class HttpServer(var scheduler: ActorRef, resultStorage: ActorRef)(implicit system: ActorSystem) extends JsonProtocols {
  implicit val materializer: Materializer = ActorMaterializer()
  implicit val executionContext: ExecutionContextExecutor = system.dispatcher
  implicit val timeout: Timeout = Timeout(5.seconds)

  private val webClients = collection.mutable.Set[ActorRef]()

  val route: Route =
    pathPrefix("api" / "v1") {
      path("task" / "submit") {
        post {
          entity(as[String]) { json =>
            val taskRequest = json.parseJson.convertTo[TaskRequest]
            onComplete(scheduler ? taskRequest) {
              case scala.util.Success(task: Task) =>
                broadcastMessage(JsObject(
                  "type" -> JsString("NEW_TASK"),
                  "data" -> JsObject(
                    "taskId" -> JsString(task.taskId),
                    "taskType" -> JsString(task.taskType),
                    "priority" -> JsString(TaskPriority.toString(task.priority)),
                    "status" -> JsString(task.status)
                  )
                ))
                complete(JsObject(
                  "success" -> JsBoolean(true),
                  "taskId" -> JsString(task.taskId),
                  "message" -> JsString("Task submitted successfully")
                ).compactPrint)
              case scala.util.Failure(e) =>
                complete(StatusCodes.InternalServerError, JsObject(
                  "success" -> JsBoolean(false),
                  "message" -> JsString(e.getMessage)
                ).compactPrint)
            }
          }
        }
      } ~
      path("task" / "result" / Segment) { taskId =>
        get {
          onComplete(resultStorage ? GetTaskStatus(taskId)) {
            case scala.util.Success(Some(status: Map[String, String] @unchecked)) =>
              complete(JsObject(
                "success" -> JsBoolean(true),
                "data" -> JsObject(status.map { case (k, v) => k -> JsString(v) })
              ).compactPrint)
            case scala.util.Success(None) =>
              complete(StatusCodes.NotFound, JsObject(
                "success" -> JsBoolean(false),
                "message" -> JsString("Task not found")
              ).compactPrint)
            case scala.util.Failure(e) =>
              complete(StatusCodes.InternalServerError, JsObject(
                "success" -> JsBoolean(false),
                "message" -> JsString(e.getMessage)
              ).compactPrint)
          }
        }
      } ~
      path("task" / "logs" / Segment) { taskId =>
        get {
          onComplete(scheduler ? GetTaskLogs(taskId)) {
            case scala.util.Success(Some(taskWithLogs: TaskWithLogs)) =>
              complete(JsObject(
                "success" -> JsBoolean(true),
                "data" -> JsObject(
                  "task" -> taskWithLogs.task.toJson,
                  "logs" -> JsArray(taskWithLogs.logs.map(_.toJson).toVector)
                )
              ).compactPrint)
            case scala.util.Success(None) =>
              complete(StatusCodes.NotFound, JsObject(
                "success" -> JsBoolean(false),
                "message" -> JsString("Task logs not found")
              ).compactPrint)
            case scala.util.Failure(e) =>
              complete(StatusCodes.InternalServerError, JsObject(
                "success" -> JsBoolean(false),
                "message" -> JsString(e.getMessage)
              ).compactPrint)
          }
        }
      } ~
      path("tasks") {
        get {
          onComplete(scheduler ? GetAllTasks()) {
            case scala.util.Success(tasks: List[Task] @unchecked) =>
              complete(JsObject(
                "success" -> JsBoolean(true),
                "data" -> JsArray(tasks.map(_.toJson))
              ).compactPrint)
            case scala.util.Failure(e) =>
              complete(StatusCodes.InternalServerError, JsObject(
                "success" -> JsBoolean(false),
                "message" -> JsString(e.getMessage)
              ).compactPrint)
          }
        }
      } ~
      path("workers") {
        get {
          onComplete(scheduler ? GetWorkerStatus()) {
            case scala.util.Success(workers: List[Map[String, String]] @unchecked) =>
              complete(JsObject(
                "success" -> JsBoolean(true),
                "data" -> JsArray(workers.map(w => JsObject(w.map { case (k, v) => k -> JsString(v) })))
              ).compactPrint)
            case scala.util.Failure(e) =>
              complete(StatusCodes.InternalServerError, JsObject(
                "success" -> JsBoolean(false),
                "message" -> JsString(e.getMessage)
              ).compactPrint)
          }
        }
      } ~
      path("worker" / Segment / "tasks") { workerId =>
        get {
          onComplete(scheduler ? GetWorkerTasks(workerId)) {
            case scala.util.Success(tasks: List[Task] @unchecked) =>
              complete(JsObject(
                "success" -> JsBoolean(true),
                "data" -> JsArray(tasks.map(_.toJson))
              ).compactPrint)
            case scala.util.Failure(e) =>
              complete(StatusCodes.InternalServerError, JsObject(
                "success" -> JsBoolean(false),
                "message" -> JsString(e.getMessage)
              ).compactPrint)
          }
        }
      }
    } ~
    path("ws") {
      handleWebSocketMessages(websocketFlow)
    } ~
    pathSingleSlash {
      getFromFile("web/index.html")
    } ~
    pathPrefix("") {
      getFromDirectory("web")
    }

  def websocketFlow: Flow[Message, Message, akka.NotUsed] = {
    val (actorRef, publisher) = Source.actorRef[String](
      100,
      akka.stream.OverflowStrategy.dropNew
    ).toMat(akka.stream.scaladsl.Sink.asPublisher(false))(akka.stream.scaladsl.Keep.both).run()

    webClients.add(actorRef)

    val sink = Sink.foreach[Message] {
      case TextMessage.Strict(text) =>
        system.log.info(s"WebSocket received: $text")
      case _ =>
    }

    val source = Source.fromPublisher(publisher).map(TextMessage(_))

    Flow.fromSinkAndSource(sink, source).watchTermination() { (_, termination) =>
      termination.onComplete { _ =>
        webClients.remove(actorRef)
      }
      akka.NotUsed
    }
  }

  def broadcastMessage(msg: JsValue): Unit = {
    val text = msg.compactPrint
    webClients.foreach { client =>
      client ! text
    }
  }

  def broadcastTaskProgress(taskId: String, progress: Int, workerId: String): Unit = {
    broadcastMessage(JsObject(
      "type" -> JsString("TASK_PROGRESS"),
      "data" -> JsObject(
        "taskId" -> JsString(taskId),
        "progress" -> JsNumber(progress),
        "workerId" -> JsString(workerId)
      )
    ))
  }

  def broadcastTaskCompleted(taskId: String, status: String, workerId: String): Unit = {
    broadcastMessage(JsObject(
      "type" -> JsString("TASK_COMPLETED"),
      "data" -> JsObject(
        "taskId" -> JsString(taskId),
        "status" -> JsString(status),
        "workerId" -> JsString(workerId)
      )
    ))
  }

  def broadcastTaskAssigned(taskId: String, workerId: String): Unit = {
    broadcastMessage(JsObject(
      "type" -> JsString("TASK_ASSIGNED"),
      "data" -> JsObject(
        "taskId" -> JsString(taskId),
        "workerId" -> JsString(workerId)
      )
    ))
  }

  def broadcastTaskLog(taskId: String, logEntry: TaskLogEntry): Unit = {
    broadcastMessage(JsObject(
      "type" -> JsString("TASK_LOG"),
      "data" -> JsObject(
        "taskId" -> JsString(taskId),
        "log" -> logEntry.toJson
      )
    ))
  }

  def start(host: String = "0.0.0.0", port: Int = 8080): Unit = {
    Http().bindAndHandle(route, host, port)
    system.log.info(s"Server started at http://$host:$port")
  }
}
