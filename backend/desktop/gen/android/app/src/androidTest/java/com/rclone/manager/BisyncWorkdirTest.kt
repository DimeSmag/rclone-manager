package com.rclone.manager

import androidx.test.ext.junit.runners.AndroidJUnit4
import androidx.test.platform.app.InstrumentationRegistry
import java.io.File
import java.util.UUID
import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith

@RunWith(AndroidJUnit4::class)
class BisyncWorkdirTest {
  @Test fun bisyncUsesAppDataDirectoryOnColdStart() {
    val context = InstrumentationRegistry.getInstrumentation().targetContext
    val fixture = File(context.cacheDir, "bisync-test-${UUID.randomUUID()}")
    val source = File(fixture, "source")
    val destination = File(fixture, "destination")
    val workdir = File(context.applicationInfo.dataDir, "bisync")

    try {
      assertTrue(source.mkdirs())
      assertTrue(destination.mkdir())
      File(source, "test.txt").writeText("bisync test")

      RcloneSafBridge.ensureInitialized(context)
      val response = RcloneSafBridge.rpc(
        "sync/bisync",
        JSONObject()
          .put("path1", source.absolutePath)
          .put("path2", destination.absolutePath)
          .put("resync", true)
      )

      assertFalse(response.toString(), response.has("error"))
      assertEquals(workdir.absolutePath, response.getString("workDir"))
      assertEquals("bisync test", File(destination, "test.txt").readText())
    } finally {
      fixture.deleteRecursively()
      workdir.listFiles { file -> file.name.contains(fixture.name) }?.forEach { it.delete() }
    }
  }
}
