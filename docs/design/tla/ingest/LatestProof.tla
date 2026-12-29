------------------------------ MODULE LatestProof ----------------------------
(***************************************************************************)
(* p3-data §5.4、p3-integration §4.6、rule-runtime §4.4～4.5。              *)
(* 实现 pkg/latest/proof_write.go、proof_read.go。                          *)
(* 暖键一列，两个安全界以后的毫秒。同毫秒撤证不能靠 ABA 重投或回填恢复。  *)
(* 省略冷键首次放行、模型兼容与 TTL，脚本单次执行间不与其他写者交错。     *)
(***************************************************************************)
EXTENDS Naturals
CONSTANT KeepRevocation
VARIABLES stamp, value, proof, revoked
vars == <<stamp, value, proof, revoked>>
Init == stamp = 0 /\ value = "none" /\ proof = FALSE /\ revoked = FALSE

\* a 和 b 代表同一合格字段的不同来源，raw 为缺资格输入。回填仅考虑同字节。
Apply(t, v, finished) ==
    /\ t >= stamp /\ stamp' = t /\ value' = v
    /\ proof' = (finished /\ v # "raw" /\
         (t > stamp \/ (value = v /\ proof) \/ ~KeepRevocation))
    /\ revoked' = (~finished \/ v = "raw" \/
         (t = stamp /\ (revoked \/ value # v)))
Backfill(t, v) ==
    /\ t >= stamp /\ stamp' = t /\ value' = v
    /\ proof' = (proof /\ t = stamp /\ value = v)
    /\ revoked' = (revoked \/ t # stamp \/ value # v)
EvictProof ==
    /\ stamp # 0 /\ proof' = FALSE /\ revoked' = TRUE
    /\ UNCHANGED <<stamp, value>>
Next ==
    \/ EvictProof
    \/ \E t \in 1..2, v \in {"a", "b", "raw"} :
         Backfill(t, v) \/ \E done \in BOOLEAN : Apply(t, v, done)
Spec == Init /\ [][Next]_vars
NoReissue == revoked => ~proof
=============================================================================
