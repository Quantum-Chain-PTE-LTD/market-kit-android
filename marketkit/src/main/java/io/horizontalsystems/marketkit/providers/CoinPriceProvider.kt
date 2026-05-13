package io.horizontalsystems.marketkit.providers

import io.horizontalsystems.marketkit.models.CoinPrice
import io.reactivex.Single
import io.reactivex.functions.BiFunction
import java.util.LinkedHashMap

interface CoinPriceProvider {
    fun getCoinPrices(coinUids: List<String>, currencyCode: String): Single<List<CoinPrice>>
}

class RoutedCoinPriceProvider(
    private val hsProvider: CoinPriceProvider,
    private val qcProvider: CoinPriceProvider?,
    private val priceSourceMappingProvider: PriceSourceMappingProvider?,
) : CoinPriceProvider {

    override fun getCoinPrices(coinUids: List<String>, currencyCode: String): Single<List<CoinPrice>> {
        val requestedCoinUids = coinUids.distinct()
        if (requestedCoinUids.isEmpty()) return Single.just(listOf())

        if (qcProvider == null || priceSourceMappingProvider == null) {
            return hsProvider.getCoinPrices(requestedCoinUids, currencyCode)
        }

        return priceSourceMappingProvider.mappedCoinUids()
            .onErrorReturnItem(setOf())
            .flatMap { mappedCoinUids ->
                val qcCoinUids = requestedCoinUids.filter { mappedCoinUids.contains(it.lowercase()) }
                val hsCoinUids = requestedCoinUids.filterNot { mappedCoinUids.contains(it.lowercase()) }

                if (qcCoinUids.isEmpty()) {
                    hsProvider.getCoinPrices(requestedCoinUids, currencyCode)
                } else {
                    val hsSingle = if (hsCoinUids.isEmpty()) {
                        Single.just(listOf())
                    } else {
                        hsProvider.getCoinPrices(hsCoinUids, currencyCode)
                    }

                    val qcSingle = qcProvider.getCoinPrices(qcCoinUids, currencyCode)
                        .onErrorResumeNext { _: Throwable ->
                            hsProvider.getCoinPrices(qcCoinUids, currencyCode)
                        }

                    Single.zip(
                        hsSingle,
                        qcSingle,
                        BiFunction<List<CoinPrice>, List<CoinPrice>, List<CoinPrice>> { hsPrices, qcPrices ->
                            mergePrices(hsPrices, qcPrices)
                        }
                    )
                }
            }
    }

    private fun mergePrices(hsPrices: List<CoinPrice>, qcPrices: List<CoinPrice>): List<CoinPrice> {
        val merged = LinkedHashMap<String, CoinPrice>()
        hsPrices.forEach { coinPrice -> merged[coinPrice.coinUid] = coinPrice }
        qcPrices.forEach { coinPrice -> merged[coinPrice.coinUid] = coinPrice }
        return merged.values.toList()
    }
}
