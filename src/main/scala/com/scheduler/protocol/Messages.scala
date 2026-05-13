package com.scheduler.protocol

import java.util.UUID

object TaskPriority {
  val HIGH = 3
  val MEDIUM = 2
  val LOW = 1

  def fromString(str: String): Int = str.toLowerCase match {
    case "high" | "高" => HIGH
    case "medium" | "中" => MEDIUM
    case "low" | "低" => LOW
    case _ => MEDIUM
  }

  def toString(priority: Int): String = priority match {
    case HIGH => "高"
    case MEDIUM => "中"
    case LOW => "低"
    case _ => "中"
  }
}

case class Task(
  taskId: String = UUID.randomUUID().toString,
  taskType: String,
  payload: String,
  status: String = "PENDING",
  progress: Int = 0,
  result: Option[String] = None,
  createdAt: Long = System.currentTimeMillis(),
  workerId: Option[String] = None,
  priority: Int = TaskPriority.MEDIUM
)

case class TaskLogEntry(
  timestamp: Long,
  level: String,
  message: String
)

case class TaskWithLogs(
  task: Task,
  logs: List[TaskLogEntry]
)

case class TaskResult(taskId: String, result: String, status: String)
case class TaskProgress(taskId: String, progress: Int)
case class TaskRequest(taskType: String, payload: String, priority: Option[String] = None)
case class WorkerRegistration(workerId: String, maxTasks: Int)
case class WorkerHeartbeat(workerId: String, load: Int)
case class AssignTask(task: Task, workerId: String)
case class TaskCompleted(taskId: String, result: String, status: String)
case class TaskLog(taskId: String, logEntry: TaskLogEntry)
case class GetTaskStatus(taskId: String)
case class GetTaskLogs(taskId: String)
case class GetAllTasks()
case class GetWorkerStatus()
case class GetWorkerTasks(workerId: String)
case class WebSocketMessage(messageType: String, data: String)
