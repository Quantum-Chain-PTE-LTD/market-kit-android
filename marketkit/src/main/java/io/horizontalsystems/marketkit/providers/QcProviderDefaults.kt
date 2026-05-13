package io.horizontalsystems.marketkit.providers

internal object QcProviderDefaults {
    const val API_VERSION = 1
    const val MAPPING_CACHE_TTL_SECONDS = 86_400L
    const val ASSET_LIST_CACHE_TTL_SECONDS = 86_400L
    const val ASSET_LIST_URL =
        "https://4fldi7jb6b.execute-api.ap-southeast-1.amazonaws.com/v1/market-kit/assets"
    const val PRICE_SOURCE_MAPPING_URL =
        "https://quantum-static-prod-s3-apse1.s3.ap-southeast-1.amazonaws.com/qwallet/market-kit/price-source-mapping.json"
}