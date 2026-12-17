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
    val fixtureMarker = "${fixture.name}_"
    var sessionPrefix: String? = null

    RcloneSafBridge.ensureInitialized(context)

    try {
      assertTrue(source.mkdirs())
      assertTrue(destination.mkdir())
      File(source, "test.txt").writeText("bisync test")

      val response = RcloneSafBridge.rpc(
        "sync/bisync",
        JSONObject()
          .put("path1", source.absolutePath)
          .put("path2", destination.absolutePath)
          .put("resync", true)
      )

      assertFalse(response.toString(), response.has("error"))
      assertEquals(workdir.absolutePath, response.getString("workDir"))
      val basePath = File(response.getString("basePath"))
      assertEquals(workdir, basePath.parentFile)
      assertTrue("Unexpected bisync session $basePath", basePath.name.contains(fixtureMarker))
      sessionPrefix = "${basePath.name}."
      for (side in 1..2) {
        val listing = File(response.getString("listing$side"))
        assertEquals(File("${basePath.path}.path$side.lst"), listing)
        assertTrue("Missing bisync listing $listing", listing.isFile)
      }
      assertEquals("bisync test", File(destination, "test.txt").readText())
    } finally {
      val fixtureRemoved = fixture.deleteRecursively()
      val remainingFiles = if (workdir.exists()) {
        checkNotNull(workdir.listFiles { file ->
          file.isFile && (sessionPrefix?.let { file.name.startsWith(it) } ?: file.name.contains(fixtureMarker))
        }) { "Could not list $workdir" }.filterNot { it.delete() }
      } else {
        emptyList()
      }
      assertTrue("Could not remove test fixture $fixture", fixtureRemoved)
      assertTrue("Could not remove bisync test files $remainingFiles", remainingFiles.isEmpty())
    }
  }
}
