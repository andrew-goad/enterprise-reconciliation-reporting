"""Rebuild CDS SQL section 10 reason candidates from reconstructed policy inputs and route (NumPy)."""
import numpy as np

from .replay_policy_routes import ROUTE_DECISION

# Priority is the numeric order of candidate_reason_priority_rank in CDS section 10.
PRIORITY = {
    100:"POLICY_STOP_BANKRUPTCY",110:"POLICY_STOP_MAJOR_DEROGATORY",120:"POLICY_STOP_SEVERE_DELINQUENCY",
    130:"POLICY_STOP_SEVERE_SYNTHETIC_RISK",140:"POLICY_STOP_SEVERE_DTI",150:"POLICY_STOP_FAILED_COUNTEROFFER",
    155:"POLICY_STOP_AGGRESSIVE_COUNTEROFFER_NOT_FEASIBLE",160:"POLICY_STOP_REQUESTED_PTI_SEVERE",
    170:"POLICY_STOP_REQUESTED_EL_SEVERE",180:"POLICY_STOP_EXPOSURE_POLICY",199:"POLICY_STOP_NO_OFFER",
    300:"MANUAL_REVIEW_FAILED_COUNTEROFFER",305:"MANUAL_REVIEW_AGGRESSIVE_COUNTEROFFER_NOT_FEASIBLE",
    310:"MANUAL_REVIEW_SEVERE_REQUESTED_STRUCTURE",320:"MANUAL_REVIEW_SYNTHETIC_RISK_REVIEW",
    330:"MANUAL_REVIEW_AFFORDABILITY_REVIEW",340:"MANUAL_REVIEW_DTI_REVIEW",350:"MANUAL_REVIEW_EXPECTED_LOSS_REVIEW",
    360:"MANUAL_REVIEW_MIXED_SIGNAL_PROFILE",370:"MANUAL_REVIEW_BORDERLINE_PROFILE",380:"MANUAL_REVIEW_HIGH_UTILIZATION",
    385:"MANUAL_REVIEW_LOW_SCORE",399:"MANUAL_REVIEW_RESIDUAL_STRATEGY_REVIEW",
    500:"COUNTEROFFER_PRODUCT_EXPOSURE_LIMIT",510:"COUNTEROFFER_AFFORDABILITY_ADJUSTMENT",
    520:"COUNTEROFFER_EXPECTED_LOSS_LIMIT",530:"COUNTEROFFER_ELEVATED_SYNTHETIC_RISK",
    585:"COUNTEROFFER_AGGRESSIVE_EXPANSION_OVERRIDE",590:"COUNTEROFFER_MULTIPLE_CONSTRAINTS",
    599:"COUNTEROFFER_FEASIBLE_REDUCED_EXPOSURE",900:"APPROVED_AS_REQUESTED",
}
CODES = [None, *PRIORITY.values()]
INDEX = {code:i for i,code in enumerate(CODES)}


def eligible(d, c, route, f):
    """The top three may change when a higher-ranked reason newly qualifies; keep the full eligible set."""
    risk, debt, pti, loss, request = (d[k] for k in ("pd","dti","pti","requestEL","request"))
    risk_stop, debt_stop = c["decline_min_estimated_pd_proxy"], c["decline_min_dti"]
    pti_stop, loss_stop = c["product_decline_min_pti"], c["product_decline_min_requested_el"]
    over_pti = pti > c["product_approve_max_pti"]
    over_loss = loss > c["product_approve_max_requested_el"]
    dec = ROUTE_DECISION[route]
    override = (c["counteroffer_allowed_flag"] & ~f["hard"] & (risk<risk_stop) & (debt<debt_stop) & f["special"])
    # Only this failure reason can add a severe-payment reason for a **failed** counteroffer.
    before_payment = ((f["rounded"]>0) & (f["rounded"]<request) &
                      (f["rounded"]>=f["minimum"]-1e-8) & (f["rounded"]<=c["product_max_approved_amount"]))
    failed_payment = before_payment & (pti*f["rounded"]/request > c["counteroffer_target_pti"] + 1e-12)
    triggers = f["risk_ref"].astype("uint8") + over_pti + f["amount_ref"] + over_loss + override
    candidate = {
        100:c["bankruptcy_policy_stop_enabled"] & d["bankrupt"],
        110:c["major_derogatory_policy_stop_enabled"] & d["major"],
        120:c["severe_delinquency_policy_stop_enabled"] & (d["delinquencies"]>=c["severe_delinquency_count_threshold"]),
        130:risk>=risk_stop, 140:debt>=debt_stop, 150:route==3,155:override & (route==3),
        160:(pti>=pti_stop) | ((route==3) & failed_payment),170:loss>=loss_stop,180:f["prod_stop"],199:True,
        300:route==2,305:override & (route==2),310:f["severe"],
        320:(risk>c["counteroffer_max_estimated_pd_proxy"]) & (risk<risk_stop),
        330:over_pti,340:(debt>c["approve_max_dti"]) & (debt<debt_stop),350:over_loss,360:f["mixed"],370:f["border"],
        380:c["high_utilization_review_enabled"] & (d["util"]>=c["high_utilization_review_threshold"]),
        385:c["low_score_review_enabled"] & (d["score"]<=c["low_score_review_threshold"]),399:True,
        500:f["amount_ref"] | ((f["max_by_amount"]==f["raw_offer"]) & (request>c["product_max_approved_amount"])),
        510:over_pti | (f["max_by_pti"]==f["raw_offer"]),520:over_loss | (f["max_by_loss"]==f["raw_offer"]),
        530:f["risk_ref"],585:override,590:triggers>1,599:True,900:True,
    }
    slots = np.zeros((len(route),3),dtype="uint8")
    n = np.zeros(len(route),dtype="uint8")
    flags = np.zeros(len(route),dtype="uint32")
    for rank,predicate in candidate.items():
        result = 3 if rank<300 else 2 if rank<500 else 1 if rank<900 else 0
        selected = predicate & (dec==result)
        code = INDEX[PRIORITY[rank]]
        flags[selected] |= np.uint32(1 << (code-1))
        visible = np.flatnonzero(selected & (n<3))
        slots[visible,n[visible]] = code
        n[selected] += 1
    return slots,flags
