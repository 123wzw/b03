package com.scheduler.actors

import akka.actor.{Actor, ActorLogging, ActorRef, Props}
import com.scheduler.protocol._
import com.scheduler.http.HttpServer
import scala.collection.mutable

class PriorityTaskQueue {
  private val highPriority = mutable.Queue[Task]()
  private val mediumPriority = mutable.Queue[Task]()
  private val lowPriority = mutable.Queue[Task]()

  def enqueue(task: Task): Unit = task.priority match {
    case TaskPriority.HIGH => highPriority.enqueue(task)
    case TaskPriority.MEDIUM => mediumPriority.enqueue(task)
    case TaskPriority.LOW => lowPriority.enqueue(task)
    case _ => mediumPriority.enqueue(task)
  }

  def dequeue(): Option[Task] = {
    if (highPriority.nonEmpty) Some(highPriority.dequeue())
    else if (mediumPriority.nonEmpty) Some(mediumPriority.dequeue())
    else if (lowPriority.nonEmpty) Some(lowPriority.dequeue())
    else None
  }

  def isEmpty: Boolean = highPriority.isEmpty && mediumPriority.isEmpty && lowPriority.isEmpty

  def size: Int = highPriority.size + mediumPriority.size + lowPriority.size

  def toList: List[Task] = highPriority.toList ++ mediumPriority.toList ++ lowPriority.toList
}

class SchedulerActor(resultStorage: ActorRef, httpServer: HttpServer) extends Actor with ActorLogging {
  private val workers = mutable.Map[String, ActorRef]()
  private val workerLoads = mutable.Map[String, Int]()
  private val workerMaxLoads = mutable.Map[String, Int]()
  private val pendingTasks = new PriorityTaskQueue()
  private val activeTasks = mutable.Map[String, Task]()
  private val taskLogs = mutable.Map[String, mutable.ListBuffer[TaskLogEntry]]()
  private val taskWorkerMap = mutable.Map[String, String]()

  override def preStart(): Unit = {
    log.info("SchedulerActor started with Priority Queue support")
    for (i <- 1 to 3) {
      val workerId = s"worker-$i"
      val worker = context.actorOf(Props(new WorkerActor(workerId, resultStorage, httpServer, self)), workerId)
      workers(workerId) = worker
      workerLoads(workerId) = 0
      workerMaxLoads(workerId) = 2
      log.info(s"Initialized worker: $workerId")
    }
    log.info(s"Total workers initialized: ${workers.size}")
  }

  def receive: Receive = {
    case WorkerRegistration(workerId, maxTasks) =>
      log.info(s"Worker registered: $workerId with maxTasks=$maxTasks")
      workerMaxLoads(workerId) = maxTasks
      if (!workerLoads.contains(workerId)) {
        workerLoads(workerId) = 0
      }

    case taskRequest: TaskRequest =>
      val priority = taskRequest.priority.map(TaskPriority.fromString).getOrElse(TaskPriority.MEDIUM)
      val task = Task(
        taskId = java.util.UUID.randomUUID().toString,
        taskType = taskRequest.taskType,
        payload = taskRequest.payload,
        status = "PENDING",
        progress = 0,
        result = None,
        createdAt = System.currentTimeMillis(),
        workerId = None,
        priority = priority
      )
      pendingTasks.enqueue(task)
      taskLogs(task.taskId) = mutable.ListBuffer[TaskLogEntry]()
      addTaskLog(task.taskId, "INFO", s"Task created with ${TaskPriority.toString(priority)} priority")

      log.info(s"Task received: ${task.taskId}, type=${task.taskType}, priority=${TaskPriority.toString(priority)}, pending queue size=${pendingTasks.size}")
      sender() ! task
      broadcastNewTask(task)
      scheduleTasks()

    case TaskProgress(taskId, progress) =>
      activeTasks.get(taskId).foreach { task =>
        val updatedTask = task.copy(progress = progress, status = if (progress >= 100) "COMPLETED" else "RUNNING")
        activeTasks(taskId) = updatedTask
        addTaskLog(taskId, "PROGRESS", s"Task progress: $progress%")
        log.debug(s"Task $taskId progress: $progress%")
      }

    case TaskLog(taskId, logEntry) =>
      addTaskLog(taskId, logEntry.level, logEntry.message)

    case TaskCompleted(taskId, result, status) =>
      log.info(s"Task completed: $taskId, status=$status")
      addTaskLog(taskId, "INFO", s"Task completed with status: $status")
      taskWorkerMap.remove(taskId).foreach { workerId =>
        workerLoads(workerId) = Math.max(0, workerLoads(workerId) - 1)
        log.info(s"Worker $workerId load decreased to ${workerLoads(workerId)}")
      }
      activeTasks.remove(taskId)
      scheduleTasks()

    case GetTaskStatus(taskId) =>
      val status = activeTasks.get(taskId).orElse {
        pendingTasks.toList.find(_.taskId == taskId)
      }
      sender() ! status

    case GetTaskLogs(taskId) =>
      val logs = taskLogs.get(taskId).map(_.toList).getOrElse(Nil)
      val task = activeTasks.get(taskId).orElse(pendingTasks.toList.find(_.taskId == taskId))
      sender() ! task.map(t => TaskWithLogs(t, logs))

    case GetAllTasks() =>
      val allTasks = pendingTasks.toList ++ activeTasks.values.toList
      sender() ! allTasks

    case GetWorkerStatus() =>
      val status = workers.keys.map { workerId =>
        val load = workerLoads.getOrElse(workerId, 0)
        val maxLoad = workerMaxLoads.getOrElse(workerId, 2)
        Map(
          "workerId" -> workerId,
          "load" -> load.toString,
          "maxLoad" -> maxLoad.toString,
          "status" -> (if (load < maxLoad) "IDLE" else "BUSY"),
          "pendingTasks" -> pendingTasks.size.toString
        )
      }.toList
      sender() ! status

    case GetWorkerTasks(workerId) =>
      val workerTasks = activeTasks.values.filter(_.workerId.contains(workerId)).toList
      sender() ! workerTasks

    case msg =>
      log.warning(s"Received unknown message: $msg")
  }

  private def addTaskLog(taskId: String, level: String, message: String): Unit = {
    val entry = TaskLogEntry(System.currentTimeMillis(), level, message)
    taskLogs.getOrElseUpdate(taskId, mutable.ListBuffer[TaskLogEntry]()).append(entry)
    httpServer.broadcastTaskLog(taskId, entry)
  }

  private def scheduleTasks(): Unit = {
    log.info(s"Scheduling tasks. Pending: ${pendingTasks.size}, Active: ${activeTasks.size}")
    log.info(s"Worker loads: ${workerLoads.mkString(", ")}")

    while (!pendingTasks.isEmpty) {
      val availableWorker = findBestAvailableWorker()
      availableWorker match {
        case Some(workerId) =>
          pendingTasks.dequeue().foreach { task =>
            workers(workerId) ! AssignTask(task, workerId)
            workerLoads(workerId) = workerLoads(workerId) + 1
            taskWorkerMap(task.taskId) = workerId
            val updatedTask = task.copy(workerId = Some(workerId), status = "ASSIGNED")
            activeTasks(task.taskId) = updatedTask
            addTaskLog(task.taskId, "INFO", s"Task assigned to $workerId")
            log.info(s"Assigned task ${task.taskId} (priority: ${TaskPriority.toString(task.priority)}) to worker $workerId. Worker load now: ${workerLoads(workerId)}")
            httpServer.broadcastTaskAssigned(task.taskId, workerId)
          }
        case None =>
          log.info("No available workers. Tasks remain in queue.")
          return
      }
    }
  }

  private def findBestAvailableWorker(): Option[String] = {
    val available = workers.keys.filter { workerId =>
      val load = workerLoads.getOrElse(workerId, 0)
      val maxLoad = workerMaxLoads.getOrElse(workerId, 2)
      load < maxLoad
    }.toList

    if (available.isEmpty) {
      None
    } else {
      val sorted = available.sortBy(workerId => workerLoads.getOrElse(workerId, 0))
      log.info(s"Available workers: ${sorted.mkString(", ")}. Selecting: ${sorted.headOption}")
      sorted.headOption
    }
  }

  private def broadcastNewTask(task: Task): Unit = {
    import spray.json._
    val message = JsObject(
      "type" -> JsString("NEW_TASK"),
      "data" -> JsObject(
        "taskId" -> JsString(task.taskId),
        "taskType" -> JsString(task.taskType),
        "priority" -> JsString(TaskPriority.toString(task.priority)),
        "status" -> JsString(task.status)
      )
    ).compactPrint
    httpServer.broadcastMessage(message)
  }
}
