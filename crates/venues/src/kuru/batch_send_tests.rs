use super::*;

#[derive(Default)]
struct SequentialClient;

impl KuruExecutionClient for SequentialClient {
    fn submit_limit(&mut self, request: KuruLimitOrderRequest) -> Result<(), KuruClientError> {
        if request.internal_order_id.as_str() == "sell-new" {
            return Err(KuruClientError::new("submit failed"));
        }
        Ok(())
    }
    fn submit_ioc(&mut self, _: KuruIocOrderRequest) -> Result<(), KuruClientError> {
        unreachable!()
    }
    fn cancel_order(&mut self, _: KuruCancelOrderRequest) -> Result<(), KuruClientError> {
        Ok(())
    }
    fn poll_events(&mut self) -> Vec<KuruOrderEvent> {
        Vec::new()
    }
}

fn cycle(post_only: bool) -> Vec<OrderRequest> {
    let mut requests = Vec::new();
    for (side, old, new) in [
        (Side::Buy, "buy-old", "buy-new"),
        (Side::Sell, "sell-old", "sell-new"),
    ] {
        requests.push(OrderRequest::Cancel(CancelOrderRequest {
            timestamp: 1,
            internal_order_id: old.into(),
            venue_order_id: Some("42".into()),
            actor_id: "Quoter:q".into(),
            instrument: "KURU1.MONUSDC".into(),
            side,
        }));
        requests.push(OrderRequest::Submit(SubmitOrderRequest {
            timestamp: 1,
            internal_order_id: new.into(),
            actor_id: "Quoter:q".into(),
            instrument: "KURU1.MONUSDC".into(),
            side,
            price: 100.0,
            quantity: 1.0,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            post_only,
            reference_price: None,
            reduce_only: false,
            priority_fee_rate: None,
        }));
    }
    requests.swap(1, 2);
    requests
}

#[test]
fn sequential_client_preserves_partial_progress_within_a_side() {
    let mut venue = KuruExecutionVenue::new(
        SequentialClient,
        KuruMarket::new("KURU1.MONUSDC", "0xmarket"),
    );
    let error = venue.send_batch(&cycle(true)).unwrap_err();
    assert_eq!(error.error.message(), "Kuru client error: submit failed");
    let ids: Vec<_> = error
        .sent_internal_order_ids
        .iter()
        .map(|id| id.as_str())
        .collect();
    assert_eq!(ids, ["buy-old", "buy-new", "sell-old"]);
}

#[test]
fn unbatched_cycle_reports_successful_requests_in_strategy_order() {
    let mut venue = KuruExecutionVenue::new(
        SequentialClient,
        KuruMarket::new("KURU1.MONUSDC", "0xmarket"),
    );
    let error = venue.send_batch(&cycle(false)).unwrap_err();
    let ids: Vec<_> = error
        .sent_internal_order_ids
        .iter()
        .map(|id| id.as_str())
        .collect();
    assert_eq!(ids, ["buy-old", "sell-old", "buy-new"]);
}
