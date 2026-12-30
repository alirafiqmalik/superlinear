------------------------- MODULE MCCampaignStorage --------------------------
(* Two campaigns that share object o2: c1 = {o1, o2}, c2 = {o2, o3}.       *)
EXTENDS CampaignStorage

MCCampaigns == {"c1", "c2"}
MCObjects == {"o1", "o2", "o3"}
MCNeed == [c \in MCCampaigns |-> IF c = "c1" THEN {"o1", "o2"} ELSE {"o2", "o3"}]
=============================================================================
