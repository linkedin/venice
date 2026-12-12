package com.linkedin.venice.controller;

import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;


/** Keep deliberate controller elections out of the baseline admin-tool fixture. */
public class MetaStoreDisableAndRecoveryTest {
  private final AdminToolE2ETest scenario = new AdminToolE2ETest();

  @BeforeClass
  public void setUp() {
    scenario.setUp(true);
  }

  @AfterClass(alwaysRun = true)
  public void cleanUp() {
    scenario.cleanUp();
  }

  @Test(timeOut = 300_000)
  public void testDurableDisableAndRecovery() throws Exception {
    scenario.runMetaSystemStoreScenario(true);
  }
}
