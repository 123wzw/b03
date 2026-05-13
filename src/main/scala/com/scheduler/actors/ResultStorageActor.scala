package com.scheduler.actors

import akka.actor.{Actor, ActorLogging}
import com.scheduler.protocol._
import redis.clients.jedis.{Jedis, JedisPool, JedisPoolConfig}
import spray.json._
import java.util.Base64
import java.nio.charset.StandardCharsets

case class TaskResultData(
  taskId: String,
  result: String,
  status: String,
  completedAt: Long,
  workerId: String
)

trait ResultStorageJsonProtocol extends DefaultJsonProtocol {
  implicit val taskResultDataFormat: RootJsonFormat[TaskResultData] = jsonFormat5(TaskResultData)
}

class ResultStorageActor(redisHost: String = "localhost", redisPort: Int = 6379) extends Actor with ActorLogging with ResultStorageJsonProtocol {
  private val poolConfig = new JedisPoolConfig()
  poolConfig.setMaxTotal(20)
  poolConfig.setMaxIdle(10)
  poolConfig.setMinIdle(5)

  private var jedisPool: JedisPool = _

  override def preStart(): Unit = {
    try {
      jedisPool = new JedisPool(poolConfig, redisHost, redisPort, 3000)
      val testJedis = jedisPool.getResource()
      testJedis.ping()
      testJedis.close()
      log.info(s"ResultStorageActor started, connected to Redis at $redisHost:$redisPort")
    } catch {
      case e: Exception =>
        log.error(e, "Failed to connect to Redis. Please ensure Redis is running.")
        throw e
    }
  }

  def receive: Receive = {
    case TaskCompleted(taskId, result, status) =>
      storeResult(taskId, result, status)

    case GetTaskStatus(taskId) =>
      val status = getTaskStatus(taskId)
      sender() ! status

    case GetAllTasks() =>
      val tasks = getAllTasks()
      sender() ! tasks

    case msg =>
      log.warning(s"Received unknown message: $msg")
  }

  private def storeResult(taskId: String, result: String, status: String): Unit = {
    var jedis: Jedis = null
    try {
      jedis = jedisPool.getResource()
      val key = s"task:$taskId"

      val taskResultData = TaskResultData(
        taskId = taskId,
        result = result,
        status = status,
        completedAt = System.currentTimeMillis(),
        workerId = ""
      )

      val jsonResult = taskResultData.toJson.compactPrint
      jedis.set(key, jsonResult)
      jedis.expire(key, 3600)

      log.info(s"Stored result for task $taskId: $status (JSON serialized)")
    } catch {
      case e: Exception =>
        log.error(e, s"Failed to store result for task $taskId")
    } finally {
      if (jedis != null) jedis.close()
    }
  }

  private def getTaskStatus(taskId: String): Option[Map[String, String]] = {
    var jedis: Jedis = null
    try {
      jedis = jedisPool.getResource()
      val key = s"task:$taskId"
      val jsonData = jedis.get(key)

      if (jsonData != null && jsonData.nonEmpty) {
        try {
          val parsed = jsonData.parseJson.convertTo[TaskResultData]
          Some(Map(
            "taskId" -> parsed.taskId,
            "result" -> parsed.result,
            "status" -> parsed.status,
            "completedAt" -> parsed.completedAt.toString,
            "workerId" -> parsed.workerId
          ))
        } catch {
          case e: Exception =>
            log.warning(s"Failed to parse JSON for task $taskId, trying legacy hash format: ${e.getMessage}")
            import scala.jdk.CollectionConverters._
            val data = jedis.hgetAll(key).asScala.toMap
            if (data.nonEmpty) Some(data) else None
        }
      } else {
        None
      }
    } catch {
      case e: Exception =>
        log.error(e, s"Failed to get status for task $taskId")
        None
    } finally {
      if (jedis != null) jedis.close()
    }
  }

  private def getAllTasks(): List[Map[String, String]] = {
    var jedis: Jedis = null
    try {
      jedis = jedisPool.getResource()
      import scala.jdk.CollectionConverters._
      val keys = jedis.keys("task:*").asScala.toList

      keys.flatMap { key =>
        val jsonData = jedis.get(key)
        if (jsonData != null && jsonData.nonEmpty) {
          try {
            val parsed = jsonData.parseJson.convertTo[TaskResultData]
            Some(Map(
              "taskId" -> parsed.taskId,
              "result" -> parsed.result,
              "status" -> parsed.status,
              "completedAt" -> parsed.completedAt.toString,
              "workerId" -> parsed.workerId
            ))
          } catch {
            case e: Exception =>
              log.warning(s"Failed to parse JSON for key $key: ${e.getMessage}")
              None
          }
        } else {
          None
        }
      }
    } catch {
      case e: Exception =>
        log.error(e, "Failed to get all tasks")
        List.empty
    } finally {
      if (jedis != null) jedis.close()
    }
  }

  private def encodeBase64(str: String): String = {
    Base64.getEncoder.encodeToString(str.getBytes(StandardCharsets.UTF_8))
  }

  private def decodeBase64(encoded: String): String = {
    new String(Base64.getDecoder.decode(encoded), StandardCharsets.UTF_8)
  }

  override def postStop(): Unit = {
    if (jedisPool != null) {
      jedisPool.close()
    }
    log.info("ResultStorageActor stopped, Redis connection pool closed")
  }
}
