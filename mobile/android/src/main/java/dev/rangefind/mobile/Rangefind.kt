package dev.rangefind.mobile

import org.json.JSONObject
import java.io.Closeable

/** One native engine session. Call blocking methods on a worker thread. */
class Rangefind internal constructor(private val bindings: Bindings) : Closeable {
    constructor() : this(NativeBindings)

    private var handle = bindings.create().also { check(it != 0L) { "Could not create Rangefind session" } }

    fun open(baseUrl: String, cacheBudgetBytes: Long = 32L * 1024 * 1024): JSONObject =
        request("open", JSONObject().put("baseUrl", baseUrl).put("cacheBudgetBytes", cacheBudgetBytes))

    fun search(query: String, anchor: JSONObject? = null, size: Int = 20): JSONObject =
        request("places.search", JSONObject().put("q", query).put("anchor", anchor).put("size", size))

    fun suggest(query: String, anchor: JSONObject? = null, inputOffset: Int = query.length): JSONObject =
        request("places.suggest", JSONObject().put("q", query).put("anchor", anchor).put("inputOffset", inputOffset))

    fun reverse(lat: Double, lon: Double): JSONObject =
        request("places.reverse", JSONObject().put("lat", lat).put("lon", lon))

    fun request(method: String, params: JSONObject = JSONObject()): JSONObject =
        when (val result = requestValue(method, params)) {
            null -> JSONObject()
            is JSONObject -> result
            else -> throw RangefindException("Expected an object for $method. Use requestValue for array and scalar results.")
        }

    /** Raw JSON access for array, scalar and nullable results. */
    @Synchronized
    fun requestValue(method: String, params: JSONObject = JSONObject()): Any? {
        check(handle != 0L) { "Rangefind session closed" }
        val message = JSONObject().put("method", method).put("params", params)
        val response = JSONObject(bindings.request(handle, message.toString()))
        if (!response.getBoolean("ok")) {
            throw RangefindException(
                response.optString("error", "Rangefind request failed"),
                response.opt("code") as? String,
                response.opt("minimumVersion") as? String
            )
        }
        return if (response.isNull("value")) null else response.get("value")
    }

    @Synchronized
    override fun close() {
        if (handle == 0L) return
        bindings.close(handle)
        handle = 0L
    }
}

class RangefindException @JvmOverloads constructor(
    message: String,
    val code: String? = null,
    val minimumVersion: String? = null
) : Exception(message)

internal interface Bindings {
    fun create(): Long
    fun request(handle: Long, json: String): String
    fun close(handle: Long)
}

internal object NativeBindings : Bindings {
    init {
        System.loadLibrary("rangefind_mobile")
        check(version() == 1) { "Unsupported Rangefind mobile ABI" }
    }

    private external fun version(): Int

    external override fun create(): Long
    external override fun request(handle: Long, json: String): String
    external override fun close(handle: Long)
}
