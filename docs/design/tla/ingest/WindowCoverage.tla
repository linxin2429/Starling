--------------------------- MODULE WindowCoverage ---------------------------
(***************************************************************************)
(* p3-ingest §5、§8.1，p3-data §5.6，p3-ingest-recovery §3.1。           *)
(* 实现 services/data/internal/data/pg/ingest_{checkpoint,recovery_repair}.go。 *)
(* 关闭须全 U、R，读须全 E。若证据齐全且扫描反复成功提交，应最终 ready。 *)
(* 一个固定截点，省略水位采样、目录版本、路由和跨代变更。                 *)
(***************************************************************************)
EXTENDS Naturals
CONSTANTS UsePrefix, Revisit, RequireWitness
U == {"u1", "u2"}
R == {"r1", "r2"}
E == {"e1", "e2", "e3"}
All == U \cup R \cup E
VARIABLES proved, stage, witness, replayDone, early, lost, scanTick
vars == <<proved, stage, witness, replayDone, early, lost, scanTick>>
Init ==
    /\ proved = {} /\ stage = 0 /\ early = FALSE /\ lost \in BOOLEAN
    /\ witness = FALSE /\ replayDone = FALSE /\ scanTick = FALSE

\* 确认重复或在事务前退出不改变持久位。物理位置另行记录，不会自动补原位。
Receipt(p) ==
    /\ proved' = proved \cup {p}
    /\ UNCHANGED <<stage, witness, replayDone, early, lost, scanTick>>
Replay ==
    /\ witness' \in {witness, TRUE}
    /\ replayDone' \in {replayDone, TRUE}
    /\ UNCHANGED <<proved, stage, early, lost, scanTick>>
Repair ==
    /\ lost /\ (RequireWitness => witness) /\ replayDone /\ "e1" \notin proved
    /\ Receipt("e1")

Covered(group, last) == IF UsePrefix THEN group \subseteq proved ELSE last \in proved
Complete ==
    CASE stage = 0 -> Covered(U, "u2")
      [] stage = 1 -> Covered(R, "r2")
      [] OTHER -> Covered(E, "e3")

\* 同代扫描成功提交才翻转观察位，提交失败或持久故障可无限停顿。
\* 扫描是否选中因缺位搁置的本轮，与扫描本身能否提交分开。
Scan ==
    /\ scanTick' = ~scanTick
    /\ IF stage < 3 /\ (Revisit \/ ~early)
       THEN /\ stage' = IF Complete THEN stage + 1 ELSE stage
            /\ early' = ~Complete
       ELSE UNCHANGED <<stage, early>>
    /\ UNCHANGED <<proved, witness, replayDone, lost>>

Next == Scan \/ Replay \/ Repair \/ \E p \in All : (~lost \/ p # "e1") /\ Receipt(p)
Spec == Init /\ [][Next]_vars
NoHoles ==
    /\ stage >= 2 => (U \cup R) \subseteq proved
    /\ stage = 3 => All \subseteq proved
AdvanceAfterProof ==
    ([]<>scanTick /\ []<>(~scanTick)) => ((All \subseteq proved) ~> (stage = 3))
WitnessBeforeRepair == (lost /\ "e1" \in proved) => witness /\ replayDone
=============================================================================
