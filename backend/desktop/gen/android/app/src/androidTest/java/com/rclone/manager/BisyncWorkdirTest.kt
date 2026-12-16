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

    fun workdirFiles(): Set<File> {
      if (!workdir.exists()) return emptySet()
      return checkNotNull(workdir.listFiles { file -> file.isFile }) { "Could not list $workdir" }.toSet()
    }

    RcloneSafBridge.ensureInitialized(context)
    val existingFiles = workdirFiles()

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
      val newListings = (workdirFiles() - existingFiles).filter { it.extension == "lst" }
      assertEquals("New bisync listings in $workdir: $newListings", 2, newListings.size)
      assertEquals("bisync test", File(destination, "test.txt").readText())
    } finally {
      val fixtureRemoved = fixture.deleteRecursively()
      val remainingFiles = (workdirFiles() - existingFiles).filterNot { it.delete() }
      assertTrue("Could not remove test fixture $fixture", fixtureRemoved)
      assertTrue("Could not remove bisync test files $remainingFiles", remainingFiles.isEmpty())
    }
  }
}
