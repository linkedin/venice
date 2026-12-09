package com.linkedin.venice.exceptions;

/**
 * An operator veto, not a materialization failure. Direct requests fail with STORE_DISABLED; admin consumers
 * terminally skip this specific condition without swallowing genuine creation failures.
 */
public class MetaSystemStoreDisabledException extends StoreDisabledException {
  public MetaSystemStoreDisabledException(String storeName) {
    super(storeName, "materialize an explicitly disabled metadata system store; use --enable-meta-store to recover");
  }
}
