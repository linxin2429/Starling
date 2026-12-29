---------------------------- MODULE CommandHistory ---------------------------
(***************************************************************************)
(* data §6.3。实现 services/data/server/leader.go 和                        *)
(* services/data/internal/biz/cmdlog/filter.go。                             *)
(* 两次任期各收到同一主键的一条递增修订。旧任期不能在换主后通过写前复核。 *)
(* 另验证设计已知残余：写前复核无法在 TDengine 落盘时挡住在途旧写。       *)
(* 只表示时序库写生效的顺序，省略连接等待时间、批内去重与 PG 权威状态。   *)
(***************************************************************************)
EXTENDS Naturals
CONSTANT CheckTerm
Terms == {1, 2}
VARIABLES leader, pc, row, highest, stalePermit
vars == <<leader, pc, row, highest, stalePermit>>
Init ==
    /\ leader = 1 /\ row = 0 /\ highest = 0 /\ stalePermit = FALSE
    /\ pc = [t \in Terms |-> "idle"]
Handoff ==
    /\ leader = 1 /\ leader' = 2
    /\ UNCHANGED <<pc, row, highest, stalePermit>>
Read(t) ==
    /\ t = leader /\ pc[t] = "idle" /\ row < t
    /\ pc' = [pc EXCEPT ![t] = "read"]
    /\ UNCHANGED <<leader, row, highest, stalePermit>>
Authorize(t) ==
    /\ pc[t] = "read" /\ (CheckTerm => t = leader)
    /\ stalePermit' = (stalePermit \/ t # leader)
    /\ pc' = [pc EXCEPT ![t] = "pending"]
    /\ UNCHANGED <<leader, row, highest>>

\* 请求已被服务端接收。丢响应、进程退出或断开连接不能决定是否最终落盘。
Resolve(t) ==
    /\ pc[t] = "pending"
    /\ pc' = [pc EXCEPT ![t] = "finished"]
    /\ row' \in {row, t}
    /\ highest' = IF row' > highest THEN row' ELSE highest
    /\ UNCHANGED <<leader, stalePermit>>
Work == \E t \in Terms : Read(t) \/ Authorize(t) \/ Resolve(t)
Next == Handoff \/ Work
Spec == Init /\ [][Next]_vars

\* 对照工况限定交接时旧主没有在途写，保留预读竞争、两任完整写入和未生效分支。
DrainedSpec == Init /\ [][(Handoff /\ pc[1] # "pending") \/ Work]_vars
NoStalePermit == ~stalePermit
MonotoneHistory == row = highest
=============================================================================
