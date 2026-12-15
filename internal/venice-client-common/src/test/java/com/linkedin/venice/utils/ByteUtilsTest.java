package com.linkedin.venice.utils;

import java.nio.ByteBuffer;
import java.util.Arrays;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;


public class ByteUtilsTest {
  @Test
  public void testHumanReadableByteCountBin() {
    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString(10), "10 B");
    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString(100), "100 B");
    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString(1000), "1000 B");
    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString(-1000), "-1000 B");

    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString(1024), "1.0 KiB");
    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString(1500), "1.5 KiB");
    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString(-1500), "-1.5 KiB");

    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString((long) Math.pow(1024, 2)), "1.0 MiB");
    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString((long) Math.pow(1024, 2) * 100), "100.0 MiB");
    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString((long) -Math.pow(1024, 2) * 100), "-100.0 MiB");

    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString((long) Math.pow(1024, 3)), "1.0 GiB");
    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString((long) Math.pow(1024, 3) * 100), "100.0 GiB");
    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString((long) -Math.pow(1024, 3) * 100), "-100.0 GiB");

    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString((long) Math.pow(1024, 4)), "1.0 TiB");
    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString((long) Math.pow(1024, 4) * 100), "100.0 TiB");
    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString((long) -Math.pow(1024, 4) * 100), "-100.0 TiB");

    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString((long) Math.pow(1024, 5)), "1.0 PiB");
    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString((long) Math.pow(1024, 5) * 100), "100.0 PiB");
    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString((long) -Math.pow(1024, 5) * 100), "-100.0 PiB");

    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString((long) Math.pow(1024, 6)), "1.0 EiB");
    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString(Long.MAX_VALUE), "8.0 EiB");
    Assert.assertEquals(ByteUtils.generateHumanReadableByteCountString(Long.MIN_VALUE), "-8.0 EiB");
  }

  @Test
  public void testCopyByteArray() {
    ByteBuffer EMPTY_BYTE_BUFFER = ByteBuffer.wrap(new byte[0]);

    Assert.assertEquals(ByteUtils.copyByteArray(EMPTY_BYTE_BUFFER).length, 0);

    byte[] data = "111222333".getBytes();
    ByteBuffer nonEmptyByteBuffer = ByteBuffer.wrap(data, 3, 3);
    Assert.assertTrue(Arrays.equals(ByteUtils.copyByteArray(nonEmptyByteBuffer), "222".getBytes()));

    ByteBuffer directBuffer = ByteBuffer.allocateDirect(data.length);
    directBuffer.put(data);
    directBuffer.flip();
    Assert.assertTrue(Arrays.equals(ByteUtils.copyByteArray(directBuffer), data));
  }

  @Test
  public void testExtractByteArray() {
    ByteBuffer EMPTY_BYTE_BUFFER = ByteBuffer.wrap(new byte[0]);

    Assert.assertEquals(ByteUtils.extractByteArray(EMPTY_BYTE_BUFFER).length, 0);

    byte[] data = "111222333".getBytes();
    ByteBuffer nonEmptyByteBuffer = ByteBuffer.wrap(data, 3, 3);
    Assert.assertTrue(Arrays.equals(ByteUtils.extractByteArray(nonEmptyByteBuffer), "222".getBytes()));

    ByteBuffer directBuffer = ByteBuffer.allocateDirect(data.length);
    directBuffer.put(data);
    directBuffer.flip();
    Assert.assertTrue(Arrays.equals(ByteUtils.extractByteArray(directBuffer), data));

    Assert.assertNull(ByteUtils.extractByteArray(null));
  }

  @Test
  public void testHash64() {
    byte[] data = "hello".getBytes();
    byte[] sameData = "hello".getBytes();
    byte[] differentData = "world".getBytes();

    // Deterministic: same input always produces same hash
    Assert.assertEquals(ByteUtils.hash64(data), ByteUtils.hash64(sameData));

    // Different inputs produce different hashes
    Assert.assertNotEquals(ByteUtils.hash64(data), ByteUtils.hash64(differentData));

    // Empty array produces a consistent hash (the FNV-1a offset basis)
    Assert.assertEquals(ByteUtils.hash64(new byte[0]), ByteUtils.hash64(new byte[0]));
  }

  @DataProvider(name = "bufferViews")
  public Object[][] bufferViews() {
    byte[] data = { 9, 8, 1, 2, 3, 7 };
    ByteBuffer slice = ByteBuffer.wrap(data, 2, 3).slice();
    ByteBuffer nested = ByteBuffer.wrap(new byte[] { 10, 9, 8, 1, 2, 3, 7, 6 }, 1, 6).slice();
    nested.position(2);
    nested.limit(5);

    ByteBuffer direct = ByteBuffer.allocateDirect(data.length);
    direct.put(data);
    direct.flip();
    direct.position(2);
    direct.limit(5);

    ByteBuffer empty = ByteBuffer.wrap(data);
    empty.position(3);
    empty.limit(3);

    return new Object[][] { { "heap-window", ByteBuffer.wrap(data, 2, 3), new byte[] { 1, 2, 3 } },
        { "heap-slice", slice, new byte[] { 1, 2, 3 } },
        { "nested-heap-slice", nested.slice(), new byte[] { 1, 2, 3 } },
        { "read-only-heap", ByteBuffer.wrap(data, 2, 3).asReadOnlyBuffer(), new byte[] { 1, 2, 3 } },
        { "read-only-heap-slice", slice.asReadOnlyBuffer(), new byte[] { 1, 2, 3 } },
        { "direct-window", direct.duplicate(), new byte[] { 1, 2, 3 } },
        { "direct-slice", direct.slice(), new byte[] { 1, 2, 3 } },
        { "read-only-direct", direct.asReadOnlyBuffer(), new byte[] { 1, 2, 3 } },
        { "empty-heap-slice", empty.slice(), new byte[0] },
        { "empty-read-only", ByteBuffer.wrap(new byte[0]).asReadOnlyBuffer(), new byte[0] } };
  }

  @Test(dataProvider = "bufferViews")
  public void testCopyByteArrayViews(String viewName, ByteBuffer source, byte[] expected) {
    int position = source.position();
    int limit = source.limit();

    byte[] actual = ByteUtils.copyByteArray(source);

    Assert.assertEquals(actual, expected, viewName);
    Assert.assertEquals(source.position(), position, viewName);
    Assert.assertEquals(source.limit(), limit, viewName);
    if (actual.length > 0) {
      actual[0] ^= 0x7f;
      Assert.assertEquals(ByteUtils.copyByteArray(source), expected, viewName);
    }
  }
}
