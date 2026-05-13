package io.horizontalsystems.marketkit.providers

import com.google.gson.Gson
import com.google.gson.JsonSyntaxException
import io.reactivex.Single
import okhttp3.OkHttpClient
import okhttp3.Request
import java.io.File
import java.util.Date
import java.util.logging.Logger

data class PriceSourceMapping(
    val version: Int = 1,
    val ttlSeconds: Long? = null,
    val coins: List<String> = listOf(),
)

interface PriceSourceMappingProvider {
    fun mappedCoinUids(): Single<Set<String>>
}

class CachedPriceSourceMappingProvider(
    cacheDir: File,
    private val mappingUrl: String,
    private val fallbackTtlSeconds: Long = QcProviderDefaults.MAPPING_CACHE_TTL_SECONDS,
) : PriceSourceMappingProvider {

    private val gson = Gson()
    private val client = OkHttpClient()
    private val cacheFile = File(cacheDir, CACHE_FILE_NAME)

    override fun mappedCoinUids(): Single<Set<String>> {
        return Single.fromCallable {
            val now = Date().time / 1000
            val cached = readCache()

            // Network-first: always pick up the latest mapping so newly added
            // QC-routed coin uids start using QcCoinPriceProvider immediately.
            try {
                val mapping = fetchMapping()
                writeCache(CachedPriceSourceMapping(now, mapping))
                mapping.normalizedCoinUids()
            } catch (error: Throwable) {
                logger.warning("Price source mapping fetch failed: ${error.message ?: error.javaClass.simpleName}")
                cached?.mapping?.normalizedCoinUids() ?: setOf()
            }
        }
    }

    private fun fetchMapping(): PriceSourceMapping {
        val request = Request.Builder()
            .url(mappingUrl)
            .build()

        client.newCall(request).execute().use { response ->
            if (!response.isSuccessful) {
                throw IllegalStateException("Unexpected response ${response.code}")
            }

            val body = response.body?.string() ?: throw IllegalStateException("Empty mapping response")
            return gson.fromJson(body, PriceSourceMapping::class.java)
                ?: throw IllegalStateException("Invalid mapping response")
        }
    }

    private fun readCache(): CachedPriceSourceMapping? {
        if (!cacheFile.exists()) return null

        return try {
            gson.fromJson(cacheFile.readText(), CachedPriceSourceMapping::class.java)
        } catch (error: JsonSyntaxException) {
            logger.warning("Price source mapping cache is invalid: ${error.message ?: error.javaClass.simpleName}")
            null
        } catch (error: Throwable) {
            logger.warning("Price source mapping cache read failed: ${error.message ?: error.javaClass.simpleName}")
            null
        }
    }

    private fun writeCache(cachedMapping: CachedPriceSourceMapping) {
        try {
            cacheFile.parentFile?.mkdirs()
            cacheFile.writeText(gson.toJson(cachedMapping))
        } catch (error: Throwable) {
            logger.warning("Price source mapping cache write failed: ${error.message ?: error.javaClass.simpleName}")
        }
    }

    private data class CachedPriceSourceMapping(
        val fetchedAt: Long,
        val mapping: PriceSourceMapping,
    ) {
        fun isExpired(now: Long, fallbackTtlSeconds: Long): Boolean {
            val ttl = mapping.ttlSeconds?.takeIf { it > 0 } ?: fallbackTtlSeconds
            return now - fetchedAt >= ttl
        }
    }

    companion object {
        private const val CACHE_FILE_NAME = "qc-price-source-mapping-cache.json"
        private val logger = Logger.getLogger(CachedPriceSourceMappingProvider::class.java.name)
    }
}

private fun PriceSourceMapping.normalizedCoinUids(): Set<String> {
    return coins.map { it.trim().lowercase() }
        .filter { it.isNotBlank() }
        .toSet()
}
