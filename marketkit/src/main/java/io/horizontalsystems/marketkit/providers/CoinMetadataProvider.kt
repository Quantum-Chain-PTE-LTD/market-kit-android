package io.horizontalsystems.marketkit.providers

import io.horizontalsystems.marketkit.models.BlockchainEntity
import io.horizontalsystems.marketkit.models.Coin
import io.horizontalsystems.marketkit.models.TokenEntity
import io.reactivex.Single

data class CoinMetadata(
    val coins: List<Coin> = listOf(),
    val blockchains: List<BlockchainEntity> = listOf(),
    val tokens: List<TokenEntity> = listOf(),
)

interface SupplementalCoinMetadataProvider {
    fun metadata(): Single<CoinMetadata>
}