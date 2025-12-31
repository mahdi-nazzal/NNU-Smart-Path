package ps.nnu.smartpath.util

import org.slf4j.{Logger, LoggerFactory}

/**
 * Logging
 *
 *
 * - We standardize logging across jobs/sinks to keep output consistent.
 * - Using SLF4J is the Spark-friendly approach (Spark uses SLF4J under the hood).
 */
trait Logging {
  @transient protected lazy val log: Logger = LoggerFactory.getLogger(getClass)

  // Convenience wrappers (optional but nice for readability)
  protected def info(msg: String): Unit = log.info(msg)
  protected def warn(msg: String): Unit = log.warn(msg)
  protected def error(msg: String): Unit = log.error(msg)
  protected def error(msg: String, t: Throwable): Unit = log.error(msg, t)
  protected def debug(msg: String): Unit = log.debug(msg)
}
