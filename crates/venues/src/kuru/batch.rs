//! Which of a cycle's requests go to the client's `batch_update` together:
//! one side's cancels and post-only limit orders, which KURU2 sends as one
//! packed call.

use super::*;

type Batch = (Vec<KuruCancelOrderRequest>, Vec<KuruLimitOrderRequest>);

/// A cancel or a post-only GTC limit: requests that never trade on arrival.
pub(super) fn can_batch(request: &OrderRequest) -> bool {
    match request {
        OrderRequest::Cancel(_) => true,
        OrderRequest::Submit(submit) => {
            submit.order_type == OrderType::Limit
                && submit.time_in_force == TimeInForce::Gtc
                && submit.post_only
        }
        // `KuruExecutionVenue::send_batch` splits replaces before batching.
        OrderRequest::Replace(_) => false,
    }
}

/// Whether one side's requests go as one packed call: at least two, all
/// `can_batch`, at least one submit. Cancel-only cycles, such as shutdown,
/// stay independent so one bad cancel cannot block the others.
fn forms_batch(requests: &[OrderRequest]) -> bool {
    let has_submit = requests
        .iter()
        .any(|request| matches!(request, OrderRequest::Submit(_)));
    requests.len() >= 2 && has_submit && requests.iter().all(can_batch)
}

/// One transaction `KuruExecutionVenue::send_batch` sends for a cycle.
#[derive(Clone, Debug, PartialEq)]
pub enum Kuru2Call {
    /// One side's cancels and post-only limits, as one packed call.
    Packed(Vec<OrderRequest>),
    /// A request sent on its own: a packed call of one order, or an IOC.
    Single(OrderRequest),
}

/// The calls `KuruExecutionVenue::send_batch` makes for a cycle's requests,
/// in order: replaces split into their cancel and submit, then, when every
/// request can batch, one side at a time as a packed call where it
/// [`forms_batch`]; otherwise each request on its own, in the strategy's
/// order, since a cycle that can trade must keep it.
pub fn plan_calls(requests: &[OrderRequest]) -> Vec<Kuru2Call> {
    let requests = split_replaces(requests);
    if !requests.iter().all(can_batch) {
        return requests.into_iter().map(Kuru2Call::Single).collect();
    }
    let mut sides = Vec::new();
    for request in &requests {
        if !sides.contains(&request.side()) {
            sides.push(request.side());
        }
    }
    let mut calls = Vec::new();
    for side in sides {
        let side_requests: Vec<OrderRequest> = requests
            .iter()
            .filter(|request| request.side() == side)
            .cloned()
            .collect();
        if forms_batch(&side_requests) {
            calls.push(Kuru2Call::Packed(side_requests));
        } else {
            calls.extend(side_requests.into_iter().map(Kuru2Call::Single));
        }
    }
    calls
}

/// A packed call's requests as the client's cancels and submits.
pub(super) fn batch_parts(
    requests: &[OrderRequest],
    market: &KuruMarket,
) -> Result<Batch, KuruRequestError> {
    let (mut cancels, mut submits) = (Vec::new(), Vec::new());
    for request in requests {
        match request {
            OrderRequest::Cancel(cancel) => cancels.push(to_kuru_cancel_order(cancel, market)?),
            OrderRequest::Submit(submit) => submits.push(to_kuru_limit_order(submit, market)?),
            OrderRequest::Replace(_) => {} // excluded by `can_batch`
        }
    }
    Ok((cancels, submits))
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::ActorId;
    use monte_execution::ReplaceOrderRequest;

    const MARKET: &str = "0x065c9d28e428a0db40191a54d33d5b7c71a9c394";

    #[test]
    fn only_cycles_of_cancels_and_post_only_limits_batch() {
        let market = KuruMarket::new("KURU2.MONUSDC", MARKET);
        let submit = |post_only| {
            OrderRequest::Submit(SubmitOrderRequest {
                timestamp: 1,
                internal_order_id: InternalOrderId::from("new"),
                actor_id: ActorId::from("Quoter:q"),
                instrument: InstrumentId::from("KURU2.MONUSDC"),
                side: Side::Sell,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::Gtc,
                price: 0.05,
                quantity: 200.0,
                post_only,
                reference_price: None,
                reduce_only: false,
                priority_fee_rate: None,
            })
        };
        let cancel = OrderRequest::Cancel(CancelOrderRequest {
            timestamp: 1,
            internal_order_id: InternalOrderId::from("old"),
            venue_order_id: Some(VenueOrderId::from("42")),
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("KURU2.MONUSDC"),
            side: Side::Sell,
        });

        let (cancels, submits) = batch_parts(&[cancel.clone(), submit(true)], &market).unwrap();
        assert_eq!(cancels[0].venue_order_id.as_str(), "42");
        assert_eq!(submits[0].internal_order_id.as_str(), "new");
        assert!(forms_batch(&[cancel.clone(), submit(true)]));
        assert!(!forms_batch(&[submit(true)]));
        assert!(!forms_batch(&[cancel.clone(), submit(false)]));
        assert!(!forms_batch(&[cancel.clone(), cancel]));
    }

    fn submit(id: &str, side: Side, order_type: OrderType, post_only: bool) -> SubmitOrderRequest {
        let time_in_force = match order_type {
            OrderType::Ioc => TimeInForce::Ioc,
            _ => TimeInForce::Gtc,
        };
        SubmitOrderRequest {
            timestamp: 1,
            internal_order_id: InternalOrderId::from(id),
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("KURU2.MONUSDC"),
            side,
            order_type,
            time_in_force,
            price: 0.05,
            quantity: 200.0,
            post_only,
            reference_price: None,
            reduce_only: false,
            priority_fee_rate: None,
        }
    }

    fn cancel(id: &str, side: Side) -> CancelOrderRequest {
        CancelOrderRequest {
            timestamp: 1,
            internal_order_id: InternalOrderId::from(id),
            venue_order_id: Some(VenueOrderId::from("42")),
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("KURU2.MONUSDC"),
            side,
        }
    }

    fn quote(id: &str, side: Side) -> OrderRequest {
        OrderRequest::Submit(submit(id, side, OrderType::Limit, true))
    }

    fn limits(requests: &[OrderRequest]) -> Vec<u64> {
        let gas = v2::Kuru2Gas::default();
        plan_calls(requests)
            .iter()
            .map(|call| gas.call_limit(call))
            .collect()
    }

    #[test]
    fn calls_are_priced_by_the_orders_each_carries() {
        // A lone quote or cancel: a packed call of one order.
        assert_eq!(limits(&[quote("b", Side::Buy)]), vec![520_000]);
        assert_eq!(
            limits(&[OrderRequest::Cancel(cancel("b", Side::Buy))]),
            vec![520_000]
        );
        // A reprice of each side: one packed call per side, cancel and place.
        let reprice = |side, old: &str, new: &str| {
            OrderRequest::Replace(ReplaceOrderRequest {
                cancel: cancel(old, side),
                submit: submit(new, side, OrderType::Limit, true),
            })
        };
        assert_eq!(
            limits(&[
                reprice(Side::Buy, "b1", "b2"),
                reprice(Side::Sell, "s1", "s2")
            ]),
            vec![620_000, 620_000]
        );
        // Quoting both sides fresh: each side alone is a single order.
        assert_eq!(
            limits(&[quote("b", Side::Buy), quote("s", Side::Sell)]),
            vec![520_000, 520_000]
        );
        // Cancel-only cycles, such as shutdown, send each cancel alone.
        assert_eq!(
            limits(&[
                OrderRequest::Cancel(cancel("b1", Side::Buy)),
                OrderRequest::Cancel(cancel("b2", Side::Buy)),
            ]),
            vec![520_000, 520_000]
        );
        // A cycle that can trade sends each request alone, an IOC at its own
        // limit.
        assert_eq!(
            limits(&[
                OrderRequest::Cancel(cancel("b1", Side::Buy)),
                OrderRequest::Submit(submit("t", Side::Buy, OrderType::Ioc, false)),
                quote("b2", Side::Buy),
            ]),
            vec![520_000, 600_000, 520_000]
        );
    }
}
