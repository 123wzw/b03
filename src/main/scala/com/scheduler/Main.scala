package com.scheduler

import akka.actor.{ActorSystem, Props}
import com.scheduler.actors.{SchedulerActor, ResultStorageActor}
import com.scheduler.http.HttpServer

object Main extends App {
  implicit val system: ActorSystem = ActorSystem("DistributedTaskScheduler")
  
  val resultStorage = system.actorOf(Props[ResultStorageActor], "resultStorage")
  
  val httpServer = new HttpServer(null, resultStorage)
  
  val scheduler = system.actorOf(Props(new SchedulerActor(resultStorage, httpServer)), "scheduler")
  
  httpServer.scheduler = scheduler
  
  httpServer.start()
}
