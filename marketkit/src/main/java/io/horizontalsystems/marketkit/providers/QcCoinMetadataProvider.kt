package io.horizontalsystems.marketkit.providers

import com.google.gson.Gson
import com.google.gson.JsonSyntaxException
import com.google.gson.annotations.SerializedName
import io.horizontalsystems.marketkit.models.BlockchainEntity
import io.horizontalsystems.marketkit.models.Coin
import io.horizontalsystems.marketkit.models.TokenEntity
import io.reactivex.Single
import okhttp3.OkHttpClient
import okhttp3.Request
import java.io.File
import java.util.Date
import java.util.logging.Logger

internal class CachedQcCoinMetadataProvider(
    cacheDir: File,
    private val assetListUrl: String,
    private val fallbackTtlSeconds: Long = QcProviderDefaults.ASSET_LIST_CACHE_TTL_SECONDS,
) : SupplementalCoinMetadataProvider {

    private val gson = Gson()
    private val client = OkHttpClient()
    private val cacheFile = File(cacheDir, CACHE_FILE_NAME)

    override fun metadata(): Single<CoinMetadata> {
        return Single.fromCallable {
            val now = Date().time / 1000
            val cached = readCache()

            // Always try the network first so freshly published tokens propagate
            // immediately. Disk cache is only a fallback for offline/error cases.
            try {
                val assetList = fetchAssetList()
                writeCache(CachedQcAssetList(now, assetList))
                logger.info("QC asset list fetched: coins=${assetList.coins?.size ?: 0} tokens=${assetList.tokens?.size ?: 0}")
                assetList.toCoinMetadata()
            } catch (error: Throwable) {
                logger.warning("QC asset list fetch failed: ${error.message ?: error.javaClass.simpleName}")
                if (cached != null && !cached.isExpired(now, fallbackTtlSeconds)) {
                    cached.assetList.toCoinMetadata()
                } else {
                    cached?.assetList?.toCoinMetadata() ?: CoinMetadata()
                }
            }
        }
    }

    private fun fetchAssetList(): QcAssetList {
        val request = Request.Builder()
            .url(assetListUrl)
            .build()

        client.newCall(request).execute().use { response ->
            if (!response.isSuccessful) {
                throw IllegalStateException("Unexpected response ${response.code}")
            }

            val body = response.body?.string() ?: throw IllegalStateException("Empty QC asset list response")
            return gson.fromJson(body, QcAssetList::class.java)
                ?: throw IllegalStateException("Invalid QC asset list response")
        }
    }

    private fun readCache(): CachedQcAssetList? {
        if (!cacheFile.exists()) return null

        return try {
            gson.fromJson(cacheFile.readText(), CachedQcAssetList::class.java)
        } catch (error: JsonSyntaxException) {
            logger.warning("QC asset list cache is invalid: ${error.message ?: error.javaClass.simpleName}")
            null
        } catch (error: Throwable) {
            logger.warning("QC asset list cache read failed: ${error.message ?: error.javaClass.simpleName}")
            null
        }
    }

    private fun writeCache(cachedAssetList: CachedQcAssetList) {
        try {
            cacheFile.parentFile?.mkdirs()
            cacheFile.writeText(gson.toJson(cachedAssetList))
        } catch (error: Throwable) {
            logger.warning("QC asset list cache write failed: ${error.message ?: error.javaClass.simpleName}")
        }
    }

    private data class CachedQcAssetList(
        val fetchedAt: Long,
        val assetList: QcAssetList,
    ) {
        fun isExpired(now: Long, fallbackTtlSeconds: Long): Boolean {
            val ttl = assetList.ttlSeconds?.takeIf { it > 0 } ?: fallbackTtlSeconds
            return now - fetchedAt >= ttl
        }
    }

    companion object {
        private const val CACHE_FILE_NAME = "qc-asset-list-cache.json"
        private val logger = Logger.getLogger(CachedQcCoinMetadataProvider::class.java.name)
    }
}

private data class QcAssetList(
    val version: Int = 1,
    val ttlSeconds: Long? = null,
    val coins: List<QcAssetCoin>? = null,
    val blockchains: List<QcAssetBlockchain>? = null,
    val tokens: List<QcAssetToken>? = null,
)

private data class QcAssetCoin(
    @SerializedName(value = "uid", alternate = ["coin_uid", "coinUid"])
    val uid: String? = null,
    val id: String? = null,
    val name: String? = null,
    val code: String? = null,
    @SerializedName(value = "market_cap_rank", alternate = ["marketCapRank"])
    val marketCapRank: Int? = null,
    @SerializedName(value = "coingecko_id", alternate = ["coinGeckoId"])
    val coinGeckoId: String? = null,
    @SerializedName(value = "image", alternate = ["icon"])
    val image: String? = null,
)

private data class QcAssetBlockchain(
    val uid: String? = null,
    val name: String? = null,
    val url: String? = null,
)

private data class QcAssetToken(
    @SerializedName(value = "coin_uid", alternate = ["coinUid"])
    val coinUid: String? = null,
    @SerializedName(value = "blockchain_uid", alternate = ["blockchainUid"])
    val blockchainUid: String? = null,
    val type: String? = null,
    val decimals: Int? = null,
    @SerializedName(value = "address", alternate = ["reference"])
    val address: String? = null,
)

private fun QcAssetList.toCoinMetadata(): CoinMetadata {
    return CoinMetadata(
        coins = coins.orEmpty().mapNotNull { it.toCoin() },
        blockchains = blockchains.orEmpty().mapNotNull { it.toBlockchainEntity() },
        tokens = tokens.orEmpty().mapNotNull { it.toTokenEntity() },
    )
}

private fun QcAssetCoin.toCoin(): Coin? {
    val normalizedUid = (uid ?: id)?.trim()?.takeIf { it.isNotBlank() } ?: return null
    val normalizedName = name?.trim()?.takeIf { it.isNotBlank() } ?: return null
    val normalizedCode = code?.trim()?.takeIf { it.isNotBlank() } ?: return null

    return Coin(
        uid = normalizedUid,
        name = normalizedName,
        code = normalizedCode.uppercase(),
        marketCapRank = marketCapRank,
        coinGeckoId = coinGeckoId?.trim()?.takeIf { it.isNotBlank() },
        image = image?.trim()?.takeIf { it.isNotBlank() },
    )
}

private fun QcAssetBlockchain.toBlockchainEntity(): BlockchainEntity? {
    val normalizedUid = uid?.trim()?.takeIf { it.isNotBlank() } ?: return null
    val normalizedName = name?.trim()?.takeIf { it.isNotBlank() } ?: return null

    return BlockchainEntity(
        uid = normalizedUid,
        name = normalizedName,
        eip3091url = url?.trim()?.takeIf { it.isNotBlank() },
    )
}

private fun QcAssetToken.toTokenEntity(): TokenEntity? {
    val normalizedCoinUid = coinUid?.trim()?.takeIf { it.isNotBlank() } ?: return null
    val normalizedBlockchainUid = blockchainUid?.trim()?.takeIf { it.isNotBlank() } ?: return null
    val normalizedType = type?.trim()?.lowercase()?.takeIf { it.isNotBlank() } ?: return null
    val normalizedReference = when (normalizedType) {
        "native" -> ""
        else -> address?.trim()?.takeIf { it.isNotBlank() } ?: return null
    }

    return TokenEntity(
        coinUid = normalizedCoinUid,
        blockchainUid = normalizedBlockchainUid,
        type = normalizedType,
        decimals = decimals,
        reference = normalizedReference,
    )
}