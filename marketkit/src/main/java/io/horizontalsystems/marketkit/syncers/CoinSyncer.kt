package io.horizontalsystems.marketkit.syncers

import android.util.Log
import io.horizontalsystems.marketkit.SyncInfo
import io.horizontalsystems.marketkit.models.*
import io.horizontalsystems.marketkit.providers.CoinMetadata
import io.horizontalsystems.marketkit.providers.HsProvider
import io.horizontalsystems.marketkit.providers.SupplementalCoinMetadataProvider
import io.horizontalsystems.marketkit.storage.CoinStorage
import io.horizontalsystems.marketkit.storage.SyncerStateDao
import io.reactivex.Single
import io.reactivex.disposables.Disposable
import io.reactivex.schedulers.Schedulers
import io.reactivex.subjects.PublishSubject

class CoinSyncer(
    private val hsProvider: HsProvider,
    private val storage: CoinStorage,
    private val syncerStateDao: SyncerStateDao,
    private val supplementalMetadataProvider: SupplementalCoinMetadataProvider? = null,
) {
    private val keyCoinsLastSyncTimestamp = "coin-syncer-coins-last-sync-timestamp"
    private val keyBlockchainsLastSyncTimestamp = "coin-syncer-blockchains-last-sync-timestamp"
    private val keyTokensLastSyncTimestamp = "coin-syncer-tokens-last-sync-timestamp"

    private var disposable: Disposable? = null

    val fullCoinsUpdatedObservable = PublishSubject.create<Unit>()

    fun sync(coinsTimestamp: Long, blockchainsTimestamp: Long, tokensTimestamp: Long) {
        val lastCoinsSyncTimestamp = syncerStateDao.get(keyCoinsLastSyncTimestamp)?.toLong() ?: 0
        val coinsOutdated = lastCoinsSyncTimestamp != coinsTimestamp

        val lastBlockchainsSyncTimestamp = syncerStateDao.get(keyBlockchainsLastSyncTimestamp)?.toLong() ?: 0
        val blockchainsOutdated = lastBlockchainsSyncTimestamp != blockchainsTimestamp

        val lastTokensSyncTimestamp = syncerStateDao.get(keyTokensLastSyncTimestamp)?.toLong() ?: 0
        val tokensOutdated = lastTokensSyncTimestamp != tokensTimestamp

        if (!coinsOutdated && !blockchainsOutdated && !tokensOutdated && supplementalMetadataProvider == null) {
            return
        }

        disposable = Single.zip(
            hsProvider.allCoinsSingle().map { it.map { coinResponse -> coinEntity(coinResponse) } },
            hsProvider.allBlockchainsSingle().map { it.map { blockchainResponse -> blockchainEntity(blockchainResponse) } },
            hsProvider.allTokensSingle().map { it.map { tokenResponse -> tokenEntity(tokenResponse) } }
        ) { r1, r2, r3 -> CoinMetadata(r1, r2, r3) }
            .flatMap { metadataWithSupplemental(it) }
            .subscribeOn(Schedulers.io())
            .observeOn(Schedulers.io())
            .subscribe({ metadata ->
                handleFetched(metadata)
                saveLastSyncTimestamps(coinsTimestamp, blockchainsTimestamp, tokensTimestamp)
            }, {
                Log.e("CoinSyncer", "sync() error", it)
            })
    }

    private fun coinEntity(response: CoinResponse): Coin =
        Coin(
            response.uid,
            response.name,
            response.code.uppercase(),
            response.market_cap_rank,
            response.coingecko_id,
            response.image
        )

    private fun blockchainEntity(response: BlockchainResponse): BlockchainEntity =
        BlockchainEntity(response.uid, response.name, response.url)

    private fun tokenEntity(response: TokenResponse): TokenEntity =
        TokenEntity(
            response.coin_uid,
            response.blockchain_uid,
            response.type,
            response.decimals,

            when (response.type) {
                "eip20" -> response.address
                "spl" -> response.address
                else -> response.address
            } ?: ""
        )

    fun stop() {
        disposable?.dispose()
        disposable = null
    }

    private fun metadataWithSupplemental(metadata: CoinMetadata): Single<CoinMetadata> {
        val metadataProvider = supplementalMetadataProvider ?: return Single.just(metadata)

        return metadataProvider.metadata()
            .map { supplementalMetadata -> metadata.merge(supplementalMetadata) }
            .onErrorReturn {
                Log.e("CoinSyncer", "supplemental metadata merge error", it)
                metadata
            }
    }

    private fun handleFetched(metadata: CoinMetadata) {
        storage.update(metadata.coins, metadata.blockchains, transform(metadata.tokens))
        fullCoinsUpdatedObservable.onNext(Unit)
    }

    private fun CoinMetadata.merge(supplemental: CoinMetadata): CoinMetadata {
        return CoinMetadata(
            coins = mergeBy(coins, supplemental.coins) { it.uid },
            blockchains = mergeBy(blockchains, supplemental.blockchains) { it.uid },
            tokens = mergeBy(tokens, supplemental.tokens) { it.tokenKey },
        )
    }

    private fun <T, K> mergeBy(base: List<T>, supplemental: List<T>, keySelector: (T) -> K): List<T> {
        val merged = LinkedHashMap<K, T>()
        base.forEach { merged[keySelector(it)] = it }
        supplemental.forEach { merged[keySelector(it)] = it }
        return merged.values.toList()
    }

    private val TokenEntity.tokenKey: String
        get() = listOf(coinUid, blockchainUid, type, reference.lowercase()).joinToString("|")

    private fun transform(tokenEntities: List<TokenEntity>): List<TokenEntity> {
        val derivationReferences = TokenType.Derivation.values().map { it.name }
        val addressTypes = TokenType.AddressType.values().map { it.name }

        var result = tokenEntities
        result = transform(
            result,
            BlockchainType.Bitcoin.uid,
            "derived",
            derivationReferences
        )
        result = transform(
            result,
            BlockchainType.Litecoin.uid,
            "derived",
            derivationReferences
        )
        result = transform(
            result,
            BlockchainType.BitcoinCash.uid,
            "address_type",
            addressTypes
        )

        return result
    }

    private fun transform(
        tokenEntities: List<TokenEntity>,
        blockchainUid: String,
        transformedType: String,
        references: List<String>
    ): List<TokenEntity> {
        val tokenEntitiesMutable = tokenEntities.toMutableList()
        val indexOfFirst = tokenEntitiesMutable.indexOfFirst {
            it.blockchainUid == blockchainUid
        }
        if (indexOfFirst != -1) {
            val tokenEntity = tokenEntitiesMutable.removeAt(indexOfFirst)
            val entities = references.map {
                tokenEntity.copy(type = transformedType, reference = it)
            }
            tokenEntitiesMutable.addAll(entities)
        }
        return tokenEntitiesMutable
    }

    private fun saveLastSyncTimestamps(coins: Long, blockchains: Long, tokens: Long) {
        syncerStateDao.save(keyCoinsLastSyncTimestamp, coins.toString())
        syncerStateDao.save(keyBlockchainsLastSyncTimestamp, blockchains.toString())
        syncerStateDao.save(keyTokensLastSyncTimestamp, tokens.toString())
    }

    fun syncInfo(): SyncInfo {
        return SyncInfo(
            coinsTimestamp = syncerStateDao.get(keyCoinsLastSyncTimestamp),
            blockchainsTimestamp = syncerStateDao.get(keyBlockchainsLastSyncTimestamp),
            tokensTimestamp = syncerStateDao.get(keyTokensLastSyncTimestamp)
        )
    }

}
