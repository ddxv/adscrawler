import pandas as pd

from adscrawler.mitm_ad_parser import mitm_scrape_ads


def test_make_creative_records_df_maps_advertiser_domain(monkeypatch) -> None:
    monkeypatch.setattr(
        mitm_scrape_ads,
        "query_api_calls_for_mitm_uuids",
        lambda **_: pd.DataFrame(
            [{"api_call_id": 42, "mitm_uuid": "request-uuid"}]
        ),
    )
    monkeypatch.setattr(
        mitm_scrape_ads,
        "query_all_domains",
        lambda **_: pd.DataFrame(
            [
                {"id": 1, "domain_name": "ads.example.com"},
                {"id": 2, "domain_name": "landing.example.com"},
            ]
        ),
    )
    adv_creatives_df = pd.DataFrame(
        [
            {
                "mitm_uuid": "request-uuid",
                "md5_hash": "creative-hash",
                "host_ad_network_tld": "ads.example.com",
                "creative_initial_domain_tld": "ads.example.com",
                "advertiser_domain_tld": "landing.example.com",
                "mmp_tld": None,
                "advertiser_store_app_id": None,
                "mmp_urls": [],
                "found_ad_network_tlds": [],
                "click_url_ids": [7],
                "advertiser_store_app_ids": None,
            }
        ]
    )
    assets_df = pd.DataFrame(
        [{"md5_hash": "creative-hash", "creative_asset_id": 11}]
    )

    creative_records_df = mitm_scrape_ads.make_creative_records_df(
        adv_creatives_df, assets_df, pgdb=object()
    )

    assert creative_records_df.loc[0, "advertiser_domain_id"] == 2
