package dev.rangefind.mobile

import org.json.JSONObject
import org.junit.Assert.*
import org.junit.Test

class RangefindTest {
    private class TestBindings : Bindings {
        var calls = 0
        var closes = 0
        override fun create() = 42L
        override fun close(handle: Long) {
            assertEquals(42L, handle)
            closes++
        }

        override fun request(handle: Long, json: String): String {
            assertEquals(42L, handle)
            calls++
            if (JSONObject(json).getString("method") == "upgrade") {
                return """{"ok":false,"error":"Update Rangefind","code":"RANGEFIND_INDEX_INCOMPATIBLE","minimumVersion":"99.0.0"}"""
            }
            if (JSONObject(json).getString("method") == "fail") {
                return """{"ok":false,"error":"unavailable"}"""
            }
            return JSONObject().put("ok", true).put("value", JSONObject(json)).toString()
        }
    }

    @Test fun reportsMinimumVersion() {
        Rangefind(TestBindings()).use { client ->
            val error = assertThrows(RangefindException::class.java) { client.request("upgrade") }
            assertEquals("99.0.0", error.minimumVersion)
            assertEquals("RANGEFIND_INDEX_INCOMPATIBLE", error.code)
        }
    }

    @Test fun requestAndClose() {
        val bindings = TestBindings()
        val client = Rangefind(bindings)
        client.use {
            val open = it.open("https://osm.rangefind.dev/", 1000)
            assertEquals("open", open.getString("method"))
            assertEquals(1000L, open.getJSONObject("params").getLong("cacheBudgetBytes"))
            val query = "Québec 🚆"
            val result = it.request("places.search", JSONObject().put("q", query))
            assertEquals(query, result.getJSONObject("params").getString("q"))
            val error = assertThrows(RangefindException::class.java) { it.request("fail") }
            assertEquals("unavailable", error.message)
        }
        client.close()
        assertThrows(IllegalStateException::class.java) { client.request("init") }
        assertEquals(3, bindings.calls)
        assertEquals(1, bindings.closes)
    }
}
