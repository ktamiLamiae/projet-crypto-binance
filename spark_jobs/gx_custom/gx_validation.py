from __future__ import annotations
import great_expectations as gx

def validate_dataframe(df) -> bool:
    context = gx.get_context(mode="ephemeral")
    data_source = context.data_sources.add_spark(name="crypto_spark")
    data_asset = data_source.add_dataframe_asset(name="crypto_asset")
    batch_definition = data_asset.add_batch_definition_whole_dataframe("crypto_batch")

    suite = gx.ExpectationSuite(name="crypto_quality_suite")
    expectations = [
        gx.expectations.ExpectColumnValuesToNotBeNull(column="trade_id"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="symbol"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="price"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="quantity"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="quote_volume"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="event_time"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="ingestion_time"),
        gx.expectations.ExpectColumnValuesToBeInSet(column="symbol", value_set=["BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT"]),
        gx.expectations.ExpectColumnValuesToBeBetween(column="price", min_value=0, strict_min=True),
        gx.expectations.ExpectColumnValuesToBeBetween(column="quantity", min_value=0, strict_min=True),
        gx.expectations.ExpectColumnValuesToBeBetween(column="quote_volume", min_value=0, strict_min=True),
    ]

    for expectation in expectations:
        suite.add_expectation(expectation)

    context.suites.add(suite)
    batch = batch_definition.get_batch(batch_parameters={"dataframe": df})
    results = batch.validate(suite)

    print("Great Expectations:", results.success)
    for result in results.results:
        print(result.expectation_config.type, ":", result.success)

    return results.success