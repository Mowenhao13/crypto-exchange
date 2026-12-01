---- MODULE OrderLifecycle ----
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Orders,
    MaxQty

VARIABLES
    status,
    original,
    filled,
    remaining,
    reason

vars == <<status, original, filled, remaining, reason>>

Statuses ==
    {"NEW", "OPEN", "PARTIALLY_FILLED", "FILLED", "EXPIRED", "CANCELED"}

TerminalStatuses == {"FILLED", "EXPIRED", "CANCELED"}
LiveStatuses == {"OPEN", "PARTIALLY_FILLED"}

Reasons ==
    {
        "NONE",
        "IOC_EXPIRED",
        "FOK_UNFILLABLE",
        "DEPTH_EXHAUSTED",
        "PROTECTION_TRIGGERED",
        "USER_CANCELED",
        "LOT_SIZE_REMAINDER"
    }

Init ==
    /\ status = [order \in Orders |-> "NEW"]
    /\ original = [order \in Orders |-> 0]
    /\ filled = [order \in Orders |-> 0]
    /\ remaining = [order \in Orders |-> 0]
    /\ reason = [order \in Orders |-> "NONE"]

SubmitRestingLimit(order) ==
    /\ status[order] = "NEW"
    /\ \E quantity \in 1..MaxQty:
        /\ original' = [original EXCEPT ![order] = quantity]
        /\ filled' = [filled EXCEPT ![order] = 0]
        /\ remaining' = [remaining EXCEPT ![order] = quantity]
        /\ status' = [status EXCEPT ![order] = "OPEN"]
        /\ reason' = [reason EXCEPT ![order] = "NONE"]

SubmitIOC(order) ==
    /\ status[order] = "NEW"
    /\ \E quantity \in 1..MaxQty:
        /\ original' = [original EXCEPT ![order] = quantity]
        /\ filled' = [filled EXCEPT ![order] = 0]
        /\ remaining' = [remaining EXCEPT ![order] = quantity]
        /\ status' = [status EXCEPT ![order] = "EXPIRED"]
        /\ reason' = [reason EXCEPT ![order] = "IOC_EXPIRED"]

SubmitUnfillableFOK(order) ==
    /\ status[order] = "NEW"
    /\ \E quantity \in 1..MaxQty:
        /\ original' = [original EXCEPT ![order] = quantity]
        /\ filled' = [filled EXCEPT ![order] = 0]
        /\ remaining' = [remaining EXCEPT ![order] = quantity]
        /\ status' = [status EXCEPT ![order] = "EXPIRED"]
        /\ reason' = [reason EXCEPT ![order] = "FOK_UNFILLABLE"]

SubmitFilledMarket(order) ==
    /\ status[order] = "NEW"
    /\ \E quantity \in 1..MaxQty:
        /\ original' = [original EXCEPT ![order] = quantity]
        /\ filled' = [filled EXCEPT ![order] = quantity]
        /\ remaining' = [remaining EXCEPT ![order] = 0]
        /\ status' = [status EXCEPT ![order] = "FILLED"]
        /\ reason' = [reason EXCEPT ![order] = "NONE"]

SubmitPartialMarket(order) ==
    /\ status[order] = "NEW"
    /\ \E quantity \in 2..MaxQty:
        /\ \E left \in 1..(quantity - 1):
            /\ original' = [original EXCEPT ![order] = quantity]
            /\ filled' = [filled EXCEPT ![order] = quantity - left]
            /\ remaining' = [remaining EXCEPT ![order] = left]
            /\ status' = [status EXCEPT ![order] = "EXPIRED"]
            /\ reason' = [reason EXCEPT ![order] = "DEPTH_EXHAUSTED"]

FillLiveOrder(order) ==
    /\ status[order] \in LiveStatuses
    /\ remaining[order] > 0
    /\ \E quantity \in 1..remaining[order]:
        /\ filled' = [filled EXCEPT ![order] = filled[order] + quantity]
        /\ remaining' = [remaining EXCEPT ![order] = remaining[order] - quantity]
        /\ status' =
            [status EXCEPT
                ![order] =
                    IF quantity = remaining[order]
                    THEN "FILLED"
                    ELSE "PARTIALLY_FILLED"]
        /\ original' = original
        /\ reason' =
            [reason EXCEPT
                ![order] =
                    IF quantity = remaining[order]
                    THEN "NONE"
                    ELSE reason[order]]

CancelLiveOrder(order) ==
    /\ status[order] \in LiveStatuses
    /\ remaining[order] > 0
    /\ status' = [status EXCEPT ![order] = "CANCELED"]
    /\ reason' = [reason EXCEPT ![order] = "USER_CANCELED"]
    /\ original' = original
    /\ filled' = filled
    /\ remaining' = remaining

Next ==
    \/
        \E order \in Orders:
            \/ SubmitRestingLimit(order)
            \/ SubmitIOC(order)
            \/ SubmitUnfillableFOK(order)
            \/ SubmitFilledMarket(order)
            \/ SubmitPartialMarket(order)
            \/ FillLiveOrder(order)
            \/ CancelLiveOrder(order)
    \/ UNCHANGED vars

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ \A order \in Orders:
        status[order] \in Statuses
        /\ original[order] \in 0..MaxQty
        /\ filled[order] \in 0..MaxQty
        /\ remaining[order] \in 0..MaxQty
        /\ reason[order] \in Reasons

QuantityInvariant ==
    \A order \in Orders:
        filled[order] + remaining[order] = original[order]

LifecycleInvariant ==
    \A order \in Orders:
        /\ (status[order] \in LiveStatuses => remaining[order] > 0)
        /\ (status[order] = "FILLED" => remaining[order] = 0)
        /\ (status[order] = "NEW" => original[order] = 0)

TerminationReasonInvariant ==
    \A order \in Orders:
        /\ (status[order] \in {"NEW", "OPEN", "PARTIALLY_FILLED", "FILLED"}
            => reason[order] = "NONE")
        /\ (status[order] = "EXPIRED" => reason[order] # "NONE")
        /\ (status[order] = "CANCELED" => reason[order] = "USER_CANCELED")

====
