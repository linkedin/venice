package com.linkedin.venice.controller.logcompaction;

import com.linkedin.venice.annotation.VisibleForTesting;
import com.linkedin.venice.controller.Admin;
import com.linkedin.venice.controller.VeniceControllerClusterConfig;
import com.linkedin.venice.controller.VeniceHelixAdmin;
import com.linkedin.venice.controller.repush.RepushJobRequest;
import com.linkedin.venice.controllerapi.RepushJobResponse;
import com.linkedin.venice.meta.StoreInfo;
import com.linkedin.venice.service.AbstractVeniceService;
import com.linkedin.venice.stats.dimensions.StoreRepushTriggerSource;
import com.linkedin.venice.utils.DaemonThreadFactory;
import com.linkedin.venice.utils.LogContext;
import java.time.Instant;
import java.time.ZoneId;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;


/**
 * This service is in charge of scheduling periodic log compaction & utilising {@link VeniceHelixAdmin} to trigger log compaction.
 *
 * The service runs in child controllers & initialised in {@link com.linkedin.venice.controller.VeniceController}.
 *
 * Workflow:
 * 1. schedules {@link LogCompactionTask} periodically to perform log compaction for all stores in the cluster
 * controlled by the {@link com.linkedin.venice.controller.VeniceController} instance that runs this LogCompactionService instance
 * 2. checks for stores that are ready for log compaction with function {@link VeniceHelixAdmin#getStoresForCompaction(String)}
 * 3. triggers compaction for each store with function {@link VeniceHelixAdmin#repushStore(RepushJobRequest)}
 *
 * See {@link CompactionManager} for the logic to determine if a store is ready for compaction
 */
public class LogCompactionService extends AbstractVeniceService {
  private static final Logger LOGGER = LogManager.getLogger(LogCompactionService.class + " [log-compaction]");

  private static final int SCHEDULED_EXECUTOR_TIMEOUT_S = 60;

  private final Admin admin;
  private final String clusterName;
  private final VeniceControllerClusterConfig clusterConfigs;

  private final ScheduledExecutorService scheduler;
  private final ThreadPoolExecutor executor;

  /**
   * Set when the service starts stopping (e.g. on loss of leadership). The in-flight cycle checks it before each store,
   * so a former leader does not keep triggering repushes while the new leader runs its own cycle.
   */
  private volatile boolean stopRequested = false;

  public LogCompactionService(Admin admin, String clusterName, VeniceControllerClusterConfig clusterConfigs) {
    this.admin = admin;
    this.clusterName = clusterName;

    this.clusterConfigs = clusterConfigs;

    scheduler = Executors.newSingleThreadScheduledExecutor(
        new DaemonThreadFactory("LogCompaction-scheduler-" + clusterName, clusterConfigs.getLogContext()));
    executor = new ThreadPoolExecutor(
        clusterConfigs.getLogCompactionThreadCount(),
        clusterConfigs.getLogCompactionThreadCount(),
        0L,
        TimeUnit.MILLISECONDS,
        new SynchronousQueue<>(),
        new DaemonThreadFactory("LogCompaction-worker-" + clusterName, clusterConfigs.getLogContext()),
        createDropAndLogPolicy(LOGGER));
  }

  @Override
  public boolean startInner() throws Exception {
    scheduler.scheduleWithFixedDelay(
        () -> executor.execute(new LogCompactionTask(clusterName)),
        clusterConfigs.getLogCompactionInitialDelayMS(),
        clusterConfigs.getLogCompactionIntervalMS(),
        TimeUnit.MILLISECONDS);
    LOGGER.info(
        "Log compaction service is started in cluster: {} with initial delay: {} ms and interval: {} ms",
        clusterName,
        clusterConfigs.getLogCompactionInitialDelayMS(),
        clusterConfigs.getLogCompactionIntervalMS());
    return true;
  }

  @Override
  public void stopInner() throws Exception {
    stopRequested = true;
    scheduler.shutdown();
    try {
      if (!scheduler.awaitTermination(SCHEDULED_EXECUTOR_TIMEOUT_S, TimeUnit.SECONDS)) {
        scheduler.shutdownNow();
        LOGGER.info(
            "Log compaction service scheduler shutdown timed out and is forcefully shutdown in cluster: {}",
            clusterName);
      }
    } catch (InterruptedException e) {
      scheduler.shutdownNow();
      LOGGER.info("Log compaction service interrupted in cluster: {}", clusterName, e);
    }

    executor.shutdown();
    try {
      if (!executor.awaitTermination(SCHEDULED_EXECUTOR_TIMEOUT_S, TimeUnit.SECONDS)) {
        executor.shutdownNow();
        LOGGER.info(
            "Log compaction service executor shutdown timed out and is forcefully shutdown in cluster: {}",
            clusterName);
      }
    } catch (InterruptedException e) {
      executor.shutdownNow();
      LOGGER.info("Log compaction executor interrupted in cluster: {}", clusterName, e);
    }
  }

  @VisibleForTesting
  boolean isStopRequested() {
    return stopRequested;
  }

  static RejectedExecutionHandler createDropAndLogPolicy(Logger logger) {
    return (r, e) -> {
      if (!e.isShutdown()) {
        logger.warn(
            "Dropping log compaction task because executor is saturated. "
                + "ActiveThreads={}, QueueSize={}, PoolSize={}",
            e.getActiveCount(),
            e.getQueue().size(),
            e.getPoolSize());
      }
    };
  }

  private class LogCompactionTask implements Runnable {
    private final String clusterName;

    private LogCompactionTask(String clusterName) {
      this.clusterName = clusterName;
    }

    @Override
    public void run() {
      LogContext.setLogContext(clusterConfigs.getLogContext());
      try {
        LOGGER.info(
            "Scheduled log compaction cycle started for cluster: {} at time: {}",
            clusterName,
            Instant.ofEpochMilli(System.currentTimeMillis()).atZone(ZoneId.systemDefault()));
        compactStoresInClusters();
        LOGGER.info(
            "Scheduled log compaction cycle ended for cluster: {} at time: {}",
            clusterName,
            Instant.ofEpochMilli(System.currentTimeMillis()).atZone(ZoneId.systemDefault()));
      } catch (Throwable e) {
        LOGGER.error("Non-Exception Throwable caught", e);
      }
    }

    private void compactStoresInClusters() {
      for (StoreInfo storeInfo: admin.getStoresForCompaction(clusterName)) {
        if (stopRequested) {
          LOGGER.info(
              "Log compaction service is stopping in cluster: {}, skipping remaining stores in this cycle",
              clusterName);
          return;
        }
        try {
          RepushJobResponse response = admin.repushStore(
              new RepushJobRequest(
                  clusterName,
                  storeInfo.getName(),
                  StoreRepushTriggerSource.SCHEDULED_FOR_LOG_COMPACTION));
          LOGGER.info(
              "Succeeded to trigger log compaction for store: {} in cluster: {} | execution ID: {}",
              response.getName(),
              clusterName,
              response.getExecutionId());
        } catch (Exception e) {
          LOGGER.error(
              "Failed to trigger log compaction for store: {} in cluster: {}",
              storeInfo.getName(),
              clusterName,
              e);
        }
      }
    }
  }
}
