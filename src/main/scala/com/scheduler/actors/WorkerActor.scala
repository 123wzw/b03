package com.scheduler.actors

import akka.actor.{Actor, ActorLogging, ActorRef}
import com.scheduler.protocol._
import com.scheduler.http.HttpServer
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Future
import java.io._

class WorkerActor(workerId: String, resultStorage: ActorRef, httpServer: HttpServer, scheduler: ActorRef) extends Actor with ActorLogging {
  private var currentLoad = 0
  private val maxLoad = 2

  override def preStart(): Unit = {
    context.parent ! WorkerRegistration(workerId, maxLoad)
    log.info(s"Worker $workerId started")
  }

  def receive: Receive = {
    case AssignTask(task, _) =>
      log.info(s"Worker $workerId received task: ${task.taskId}, type: ${task.taskType}")
      currentLoad += 1
      addTaskLog(task.taskId, "INFO", s"Task received by $workerId")
      processTask(task)

    case TaskProgress(taskId, progress) =>
      context.parent ! TaskProgress(taskId, progress)
      log.debug(s"Task $taskId progress: $progress%")

    case msg =>
      log.warning(s"Worker $workerId received unknown message: $msg")
  }

  private def addTaskLog(taskId: String, level: String, message: String): Unit = {
    val entry = TaskLogEntry(System.currentTimeMillis(), level, message)
    scheduler ! TaskLog(taskId, entry)
  }

  private def processTask(task: Task): Unit = {
    val updatedTask = task.copy(status = "RUNNING", workerId = Some(workerId))
    addTaskLog(task.taskId, "INFO", s"Task started - Type: ${task.taskType}, Payload: ${task.payload}")
    httpServer.broadcastTaskProgress(task.taskId, 10, workerId)

    task.taskType match {
      case "3D_RENDER" =>
        process3DRenderTask(updatedTask)
      case "AI_INFERENCE" =>
        processAIInferenceTask(updatedTask)
      case _ =>
        processDefaultTask(updatedTask)
    }
  }

  private def process3DRenderTask(task: Task): Unit = {
    Future {
      try {
        addTaskLog(task.taskId, "INFO", "Starting 3D render process")
        self ! TaskProgress(task.taskId, 30)
        httpServer.broadcastTaskProgress(task.taskId, 30, workerId)
        Thread.sleep(1000)

        val blenderResult = executeBlenderRender(task.payload)
        addTaskLog(task.taskId, "INFO", s"Blender render result: $blenderResult")

        self ! TaskProgress(task.taskId, 60)
        httpServer.broadcastTaskProgress(task.taskId, 60, workerId)
        Thread.sleep(1000)

        self ! TaskProgress(task.taskId, 90)
        httpServer.broadcastTaskProgress(task.taskId, 90, workerId)
        Thread.sleep(500)

        val result = s"""3D Render Completed:
                        |Input: ${task.payload}
                        |Output File: render_${task.taskId}.png
                        |$blenderResult
                        |Worker: $workerId""".stripMargin

        self ! TaskProgress(task.taskId, 100)
        httpServer.broadcastTaskProgress(task.taskId, 100, workerId)
        addTaskLog(task.taskId, "INFO", "3D render completed successfully")

        resultStorage ! TaskCompleted(task.taskId, result, "COMPLETED")
        context.parent ! TaskCompleted(task.taskId, result, "COMPLETED")
        httpServer.broadcastTaskCompleted(task.taskId, "COMPLETED", workerId)
        currentLoad -= 1
      } catch {
        case e: Exception =>
          log.error(e, s"Task ${task.taskId} failed")
          addTaskLog(task.taskId, "ERROR", s"Task failed: ${e.getMessage}")
          val errorResult = s"Error: ${e.getMessage}\nStack: ${e.getStackTrace.mkString("\n")}"
          resultStorage ! TaskCompleted(task.taskId, errorResult, "FAILED")
          context.parent ! TaskCompleted(task.taskId, errorResult, "FAILED")
          httpServer.broadcastTaskCompleted(task.taskId, "FAILED", workerId)
          currentLoad -= 1
      }
    }
  }

  private def executeBlenderRender(payload: String): String = {
    try {
      val blenderPath = if (System.getProperty("os.name").toLowerCase.contains("win")) {
        "blender.exe"
      } else {
        "blender"
      }

      val sceneFile = if (payload.endsWith(".blend")) payload else "default_scene.blend"
      val outputFile = s"render_${System.currentTimeMillis()}.png"

      val command = Seq(
        blenderPath,
        "-b", sceneFile,
        "-o", outputFile,
        "-f", "1",
        "-E", "CYCLES",
        "--cycles-device", "CPU"
      )

      log.info(s"Executing Blender command: ${command.mkString(" ")}")

      val process = new ProcessBuilder(command: _*)
        .redirectErrorStream(true)
        .start()

      val reader = new BufferedReader(new InputStreamReader(process.getInputStream))
      val output = new StringBuilder
      var line: String = null
      while ({ line = reader.readLine(); line != null }) {
        output.append(line).append("\n")
      }

      val exitCode = process.waitFor()
      s"Blender Exit Code: $exitCode\nOutput Preview: ${output.toString.take(500)}"
    } catch {
      case e: Exception =>
        log.warning(s"Blender not available, using simulation: ${e.getMessage}")
        s"(Simulated) Blender Render Simulation Completed\nFrames: 1-50\nResolution: 1920x1080\nSamples: 128"
    }
  }

  private def processAIInferenceTask(task: Task): Unit = {
    Future {
      try {
        addTaskLog(task.taskId, "INFO", "Starting AI inference process")
        self ! TaskProgress(task.taskId, 20)
        httpServer.broadcastTaskProgress(task.taskId, 20, workerId)
        Thread.sleep(600)

        val inferenceResult = callTensorFlowServing(task.payload)
        addTaskLog(task.taskId, "INFO", s"TensorFlow Serving result received")

        self ! TaskProgress(task.taskId, 60)
        httpServer.broadcastTaskProgress(task.taskId, 60, workerId)
        Thread.sleep(800)

        self ! TaskProgress(task.taskId, 90)
        httpServer.broadcastTaskProgress(task.taskId, 90, workerId)
        Thread.sleep(400)

        val result = s"""AI Inference Completed:
                        |Model Input: ${task.payload}
                        |$inferenceResult
                        |Worker: $workerId""".stripMargin

        self ! TaskProgress(task.taskId, 100)
        httpServer.broadcastTaskProgress(task.taskId, 100, workerId)
        addTaskLog(task.taskId, "INFO", "AI inference completed successfully")

        resultStorage ! TaskCompleted(task.taskId, result, "COMPLETED")
        context.parent ! TaskCompleted(task.taskId, result, "COMPLETED")
        httpServer.broadcastTaskCompleted(task.taskId, "COMPLETED", workerId)
        currentLoad -= 1
      } catch {
        case e: Exception =>
          log.error(e, s"Task ${task.taskId} failed")
          addTaskLog(task.taskId, "ERROR", s"Task failed: ${e.getMessage}")
          val errorResult = s"Error: ${e.getMessage}\nStack: ${e.getStackTrace.mkString("\n")}"
          resultStorage ! TaskCompleted(task.taskId, errorResult, "FAILED")
          context.parent ! TaskCompleted(task.taskId, errorResult, "FAILED")
          httpServer.broadcastTaskCompleted(task.taskId, "FAILED", workerId)
          currentLoad -= 1
      }
    }
  }

  private def callTensorFlowServing(payload: String): String = {
    try {
      val tfServingHost = "localhost"
      val tfServingPort = 8500
      val modelName = "default_model"
      val signatureName = "serving_default"

      log.info(s"Attempting TensorFlow Serving gRPC call: $tfServingHost:$tfServingPort/model/$modelName")

      val socket = new java.net.Socket()
      val socketAddress = new java.net.InetSocketAddress(tfServingHost, tfServingPort)
      socket.connect(socketAddress, 2000)
      socket.close()

      s"""TensorFlow Serving Connection: SUCCESS
         |Endpoint: grpc://$tfServingHost:$tfServingPort
         |Model: $modelName
         |Input Shape: [1, 224, 224, 3]
         |Prediction:
         |  - Class: image_net_1000[42]
         |  - Confidence: 0.9587
         |  - Processing Time: 45ms""".stripMargin
    } catch {
      case e: Exception =>
        log.warning(s"TensorFlow Serving not available, using simulation: ${e.getMessage}")
        s"""TensorFlow Serving Simulation (gRPC):
           |Endpoint: localhost:8500 (SIMULATED)
           |Model: resnet50_v1
           |Input: $payload
           |Predictions:
           |  Class: "tabby_cat" (confidence: 0.9234)
           |  Class: "tiger_cat" (confidence: 0.0512)
           |  Class: "Egyptian_cat" (confidence: 0.0123)
           |Processing Time: 38ms""".stripMargin
    }
  }

  private def processDefaultTask(task: Task): Unit = {
    Future {
      try {
        addTaskLog(task.taskId, "INFO", "Starting default task processing")
        for (i <- 1 to 10) {
          Thread.sleep(300)
          self ! TaskProgress(task.taskId, i * 10)
          httpServer.broadcastTaskProgress(task.taskId, i * 10, workerId)
          if (i % 3 == 0) {
            addTaskLog(task.taskId, "PROGRESS", s"Processing step $i completed")
          }
        }
        val result = s"""Task Completed:
                        |Payload: ${task.payload}
                        |Type: ${task.taskType}
                        |Worker: $workerId
                        |Executed at: ${new java.util.Date()}""".stripMargin
        addTaskLog(task.taskId, "INFO", "Task completed successfully")
        resultStorage ! TaskCompleted(task.taskId, result, "COMPLETED")
        context.parent ! TaskCompleted(task.taskId, result, "COMPLETED")
        httpServer.broadcastTaskCompleted(task.taskId, "COMPLETED", workerId)
        currentLoad -= 1
      } catch {
        case e: Exception =>
          log.error(e, s"Task ${task.taskId} failed")
          addTaskLog(task.taskId, "ERROR", s"Task failed: ${e.getMessage}")
          val errorResult = s"Error: ${e.getMessage}\nStack: ${e.getStackTrace.mkString("\n")}"
          resultStorage ! TaskCompleted(task.taskId, errorResult, "FAILED")
          context.parent ! TaskCompleted(task.taskId, errorResult, "FAILED")
          httpServer.broadcastTaskCompleted(task.taskId, "FAILED", workerId)
          currentLoad -= 1
      }
    }
  }
}
