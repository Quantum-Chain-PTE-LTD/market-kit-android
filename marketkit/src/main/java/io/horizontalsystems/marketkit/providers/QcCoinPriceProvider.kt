package io.horizontalsystems.marketkit.providers

import io.horizontalsystems.marketkit.models.CoinPrice
import io.horizontalsystems.marketkit.models.CoinPriceResponse
import io.reactivex.Single
import retrofit2.http.GET
import retrofit2.http.Query

class QcCoinPriceProvider(
    baseUrl: String,
    apiVersion: Int,
    apiKey: String,
) : CoinPriceProvider {

    private val service by lazy {
        RetrofitUtils.build(
            "${baseUrl.trimEnd('/')}/",
            mapOf("Authorization" to apiKey)
        ).create(QcService::class.java)
    }

    override fun getCoinPrices(coinUids: List<String>, currencyCode: String): Single<List<CoinPrice>> {
        val uniqueCoinUids = coinUids.distinct()
        if (uniqueCoinUids.isEmpty()) return Single.just(listOf())

        return service.getCoinPrices(
            uids = uniqueCoinUids.joinToString(separator = ","),
            currencyCode = currencyCode,
        ).map { coinPrices ->
            coinPrices.mapNotNull { coinPriceResponse ->
                coinPriceResponse.coinPrice(currencyCode)
            }
        }
    }

    private interface QcService {
        @GET("coins")
        fun getCoinPrices(
            @Query("uids") uids: String,
            @Query("currency") currencyCode: String,
            @Query("fields") fields: String = coinPriceFields,
        ): Single<List<CoinPriceResponse>>
    }

    companion object {
        private const val coinPriceFields = "uid,price,price_change_24h,price_change_1d,last_updated"
    }
}
