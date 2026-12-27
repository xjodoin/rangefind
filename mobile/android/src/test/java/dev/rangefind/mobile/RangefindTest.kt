package dev.rangefind.mobile

import org.json.JSONObject
import org.junit.Assert.*
import org.junit.Test
import java.util.concurrent.atomic.AtomicLong

class RangefindTest {
    private class TestBindings : Bindings {
        var calls = 0
        var closes = 0
        var cancelled = 0L
        private val ids = AtomicLong(1L)
        override fun create() = 42L
        override fun nextRequestId() = ids.getAndIncrement()
        override fun cancel(handle: Long, requestId: Long) {
            assertEquals(42L, handle)
            cancelled = requestId
        }
        override fun close(handle: Long) {
            assertEquals(42L, handle)
            closes++
        }

        override fun requestBytes(handle: Long, input: ByteArray, requestId: Long): ByteArray {
            assertEquals(42L, handle)
            calls++
            val json = String(input, Charsets.UTF_8)
            val method = JSONObject(json).getString("method")
            val reply = when (method) {
                "upgrade" -> """{"ok":false,"error":"Update Rangefind","code":"RANGEFIND_INDEX_INCOMPATIBLE","minimumVersion":"99.0.0"}"""
                "fail" -> """{"ok":false,"error":"unavailable"}"""
                else -> JSONObject().put("ok", true).put("value", JSONObject(json)).toString()
            }
            return reply.toByteArray(Charsets.UTF_8)
        }
    }

    @Test fun reportsMinimumVersion() {
        Rangefind(TestBindings()).use { client ->
            val error = assertThrows(RangefindException::class.java) { client.request("upgrade") }
            assertEquals("99.0.0", error.minimumVersion)
            assertEquals("RANGEFIND_INDEX_INCOMPATIBLE", error.code)
        }
    }

    @Test fun requestCancelAndClose() {
        val bindings = TestBindings()
        val client = Rangefind(bindings)
        client.use {
            val open = it.open("https://osm.rangefind.dev/", 1000, cacheDir = "/tmp/rf")
            assertEquals("open", open.getString("method"))
            assertEquals(1000L, open.getJSONObject("params").getLong("cacheBudgetBytes"))
            assertEquals("/tmp/rf", open.getJSONObject("params").getString("cacheDir"))
            val query = "Québec 🚆"
            val result = it.request("places.search", JSONObject().put("q", query))
            assertEquals(query, result.getJSONObject("params").getString("q"))
            val reqId = it.nextRequestId()
            it.cancel(reqId)
            assertEquals(reqId, bindings.cancelled)
            val route = it.route(45.5, -73.5, 45.6, -73.4, alternatives = 1)
            assertEquals("route", route.getString("method"))
            val error = assertThrows(RangefindException::class.java) { it.request("fail") }
            assertEquals("unavailable", error.message)
        }
        client.close()
        assertThrows(IllegalStateException::class.java) { client.request("init") }
        assertEquals(4, bindings.calls)
        assertEquals(1, bindings.closes)
    }
}
