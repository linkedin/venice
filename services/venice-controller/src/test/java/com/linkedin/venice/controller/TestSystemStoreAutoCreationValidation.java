package com.linkedin.venice.controller;

import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.linkedin.venice.common.VeniceSystemStoreType;
import com.linkedin.venice.exceptions.MetaSystemStoreDisabledException;
import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.meta.OfflinePushStrategy;
import com.linkedin.venice.meta.PersistenceType;
import com.linkedin.venice.meta.ReadStrategy;
import com.linkedin.venice.meta.ReadWriteStoreRepository;
import com.linkedin.venice.meta.RoutingStrategy;
import com.linkedin.venice.meta.Store;
import com.linkedin.venice.meta.SystemStoreAttributes;
import com.linkedin.venice.meta.SystemStoreAttributesImpl;
import com.linkedin.venice.meta.Version;
import com.linkedin.venice.meta.VersionImpl;
import com.linkedin.venice.meta.VersionStatus;
import com.linkedin.venice.meta.ZKStore;
import com.linkedin.venice.utils.locks.ClusterLockManager;
import java.util.Collections;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;


public class TestSystemStoreAutoCreationValidation {
  @DataProvider(name = "systemStoreTypes")
  public Object[][] systemStoreTypes() {
    return new Object[][] { { VeniceSystemStoreType.META_STORE }, { VeniceSystemStoreType.DAVINCI_PUSH_STATUS_STORE } };
  }

  @Test(dataProvider = "systemStoreTypes")
  public void testFailedFirstCreationStillRepairsUnlessExplicitlyDisabled(VeniceSystemStoreType systemStoreType) {
    // Setup a regular Venice store
    String testStoreName = "test_store";
    Store veniceStore = new ZKStore(
        testStoreName,
        "test_customer",
        0L,
        PersistenceType.ROCKS_DB,
        RoutingStrategy.CONSISTENT_HASH,
        ReadStrategy.ANY_OF_ONLINE,
        OfflinePushStrategy.WAIT_N_MINUS_ONE_REPLCIA_PER_PARTITION,
        0,
        1000L,
        1000L,
        null,
        null,
        1);
    ReadWriteStoreRepository mockRepository = mock(ReadWriteStoreRepository.class);
    when(mockRepository.getStoreOrThrow(testStoreName)).thenReturn(veniceStore);
    when(mockRepository.getStore(testStoreName)).thenReturn(veniceStore);
    HelixVeniceClusterResources mockResources = mock(HelixVeniceClusterResources.class);
    when(mockResources.getStoreMetadataRepository()).thenReturn(mockRepository);
    when(mockResources.getClusterLockManager()).thenReturn(new ClusterLockManager("testCluster"));
    VeniceHelixAdmin mockHelixAdmin = mock(VeniceHelixAdmin.class);
    when(mockHelixAdmin.getHelixVeniceClusterResources(any())).thenReturn(mockResources);
    Version mockNewVersion = mock(Version.class);
    when(mockNewVersion.getNumber()).thenReturn(2);
    when(mockHelixAdmin.incrementVersionIdempotent(anyString(), anyString(), anyString(), anyInt(), anyInt()))
        .thenReturn(mockNewVersion);
    doCallRealMethod().when(mockHelixAdmin)
        .validateAndMaybeRetrySystemStoreAutoCreation(anyString(), anyString(), any());
    doCallRealMethod().when(mockHelixAdmin).checkMetaSystemStoreNotExplicitlyDisabled(anyString(), anyString());
    // A metadata veto must not affect DaVinci push-status creation or retries.
    veniceStore.setStoreMetaSystemStoreExplicitlyDisabled(systemStoreType != VeniceSystemStoreType.META_STORE);

    mockHelixAdmin.validateAndMaybeRetrySystemStoreAutoCreation("testCluster", testStoreName, systemStoreType);

    // Add STARTED system store version and verify that method will throw exception.
    veniceStore.setStoreMetaSystemStoreEnabled(true);
    veniceStore.setDaVinciPushStatusStoreEnabled(true);
    String systemStoreName = systemStoreType.getSystemStoreName(testStoreName);
    Version version = new VersionImpl(systemStoreName, 1, "dummy_id");
    version.setStatus(VersionStatus.STARTED);
    SystemStoreAttributes systemStoreAttributes = new SystemStoreAttributesImpl();
    systemStoreAttributes.setCurrentVersion(0);
    systemStoreAttributes.setLargestUsedVersionNumber(1);
    systemStoreAttributes.setVersions(Collections.singletonList(version));
    veniceStore.setSystemStores(Collections.singletonMap(systemStoreType.getPrefix(), systemStoreAttributes));
    String expectedExceptionMessage =
        "System store:" + systemStoreName + " push is still ongoing, will check it again. This is not an error.";
    assertThrowsWithExceptionMessage(
        () -> mockHelixAdmin
            .validateAndMaybeRetrySystemStoreAutoCreation("testCluster", testStoreName, systemStoreType),
        expectedExceptionMessage);

    // Failed initial versions and retained history without a version remain repairable for untouched stores.
    version.setStatus(VersionStatus.ERROR);
    mockHelixAdmin.validateAndMaybeRetrySystemStoreAutoCreation("testCluster", testStoreName, systemStoreType);
    verify(mockHelixAdmin, times(1))
        .incrementVersionIdempotent(anyString(), anyString(), anyString(), anyInt(), anyInt());

    systemStoreAttributes.setVersions(Collections.emptyList());
    mockHelixAdmin.validateAndMaybeRetrySystemStoreAutoCreation("testCluster", testStoreName, systemStoreType);
    verify(mockHelixAdmin, times(2))
        .incrementVersionIdempotent(anyString(), anyString(), anyString(), anyInt(), anyInt());
    verify(mockHelixAdmin, times(2)).writeEndOfPush("testCluster", systemStoreName, 2, true);

    if (systemStoreType == VeniceSystemStoreType.META_STORE) {
      veniceStore.setStoreMetaSystemStoreExplicitlyDisabled(true);
      veniceStore.setStoreMetaSystemStoreEnabled(false);
      veniceStore.setSystemStores(Collections.emptyMap());
      Assert.expectThrows(
          MetaSystemStoreDisabledException.class,
          () -> mockHelixAdmin
              .validateAndMaybeRetrySystemStoreAutoCreation("testCluster", testStoreName, systemStoreType));
      verify(mockHelixAdmin, times(2))
          .incrementVersionIdempotent(anyString(), anyString(), anyString(), anyInt(), anyInt());
    }

  }

  private void assertThrowsWithExceptionMessage(Runnable runnable, String exceptionMessage) {
    Assert.assertEquals(Assert.expectThrows(VeniceException.class, runnable::run).getMessage(), exceptionMessage);
  }
}
