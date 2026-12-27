------------------------------ MODULE Replica ------------------------------
(* What node.blood does, without the timing. TLC tries every order of events in a small world:  *)
(* messages late, repeated, out of order or lost, power cuts with any part of the unflushed     *)
(* writes surviving, and damage to one machine's disk.                                          *)
(*                                                                                              *)
(* Messages aren't kept one by one, which would make far too many states:                       *)
(*   - A leader's log only grows during its term. So every Append it ever sent is a piece of    *)
(*     `offered[term]`, and a machine may receive any piece at any time.                        *)
(*   - An answer that says "I have 5" also says "I have 4", so only the highest counts.         *)
(*   - A vote that was sent can be counted at any time. Losing it is never counting it.         *)
(*                                                                                              *)
(* A copy of everything before it is an entry like any other, in one piece. Once it's committed,  *)
(* machines drop what it stands for. `log` still has that, so that TLC can compare, but `start`  *)
(* says how much of it the machine really lost.                                                 *)
(*                                                                                              *)
(* Seats aren't in here, only which machines count. The first three do, and with `Spares` another   *)
(* one can come for one of them, in two steps. Those are entries that say who counts from there on. *)
(*                                                                                              *)
(* Left out: timers, the question before an election, stepping down, reads, and the notes about *)
(* flushes. The simulator covers those. Here a machine whose disk was damaged always knows how  *)
(* far it had vouched, which node.blood has to work out from the disk.                          *)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS Machines, Spares, MaxTerm, MaxLog, MaxCrashes, MaxDamage,
          Copies,       \* whether the start of the log is ever dropped
          Flaw          \* "none", or a mistake that TLC should catch
Nobody == "nobody"
ASSUME Flaw \in {"none", "votes twice", "votes for a shorter log", "sends before flushing",
                 "counts its own unflushed copy", "commits an older term's entry",
                 "forgets what it vouched for", "leads while damaged", "trusts its unchecked tail",
                 "ignores the chain", "asks before flushing",
                 "drops before the copy is committed", "goes on before it has started over",
                 "swaps in one step", "changes before the last is certain"}

VARIABLES
  term, vote, role, log,            \* in memory
  promised,                         \* the furthest place it may have vouched for
  sureTerm, sureVote, sureLog,      \* on disk, flushed
  heldVote, heldHave,               \* answers waiting for a flush
  asked,                            \* [term, from, last]: requests for votes
  given,                            \* [term, from, to]: votes
  offered, told,                    \* by term: the leader's log, and what it said is committed
  have,                             \* by term and machine: how far it has the leader's log, flushed
  crashes, damage,
  start, sureStart,                 \* how much of the start of the log is gone, in memory and on disk
  copies,                           \* the <<index, term>> of every entry that's a copy
  changes,                          \* every <<index, term, who counts>> that says so. A copy is one too
  committed,                        \* every <<index, term>> that was ever committed
  leaders                           \* every <<term, machine>> that won

memory == <<term, vote, role, log, promised>>
disk   == <<sureTerm, sureVote, sureLog>>
helds  == <<heldVote, heldHave>>
net    == <<asked, given, offered, told, have>>
limits == <<crashes, damage>>
seen   == <<committed, leaders>>
starts == <<start, sureStart, copies, changes>>
vars   == <<memory, disk, helds, net, limits, seen, starts>>
Terms  == 1..MaxTerm

Max(a, b) == IF a > b THEN a ELSE b
Min(a, b) == IF a < b THEN a ELSE b
Spot(l)   == [term |-> IF l = <<>> THEN 0 ELSE l[Len(l)], index |-> Len(l)]
Before(a, b) == a.term < b.term \/ (a.term = b.term /\ a.index < b.index)
TermAt(l, i) == IF i = 0 THEN 0 ELSE l[i]
First        == Machines \ Spares
Quorum       == Cardinality(First) \div 2 + 1
\* Who counts, as far as a machine with this log knows: the last entry that says so, committed or not. If the start
\* is gone and nothing after it says so, it doesn't know.
SaidAt(l, from) == LET at == {c \in changes : c[1] > from /\ c[1] <= Len(l) /\ l[c[1]] = c[2]}
                   IN  IF at = {} THEN {} ELSE {CHOOSE c \in at : \A d \in at : d[1] <= c[1]}
Counts(m)    == LET said == SaidAt(log[m], start[m]) IN
                IF said # {} THEN (CHOOSE c \in said : TRUE)[3]
                ELSE IF m \in Spares \/ start[m] > 0 THEN {} ELSE First
Majority(m, s)  == Cardinality(s \cap Counts(m)) >= Quorum
Vouched(m)   == IF Before(Spot(log[m]), promised[m]) /\ Flaw # "forgets what it vouched for"
                THEN promised[m] ELSE Spot(log[m])
Damaged(m)   == Before(Spot(log[m]), promised[m])

\* An entry is just its term: a leader puts at most one entry in each place.
Init ==
  /\ term = [m \in Machines |-> 0]     /\ vote = [m \in Machines |-> Nobody]
  /\ role = [m \in Machines |-> "follower"]
  /\ log = [m \in Machines |-> <<>>]
  /\ promised = [m \in Machines |-> [term |-> 0, index |-> 0]]
  /\ sureTerm = [m \in Machines |-> 0] /\ sureVote = [m \in Machines |-> Nobody]
  /\ sureLog = [m \in Machines |-> <<>>]
  /\ heldVote = [m \in Machines |-> FALSE] /\ heldHave = [m \in Machines |-> 0]
  /\ asked = {} /\ given = {}
  /\ offered = [t \in Terms |-> <<>>]  /\ told = [t \in Terms |-> 0]
  /\ have = [t \in Terms |-> [m \in Machines |-> 0]]
  /\ crashes = 0 /\ damage = 0 /\ committed = {} /\ leaders = {}
  /\ start = [m \in Machines |-> 0] /\ sureStart = [m \in Machines |-> 0] /\ copies = {} /\ changes = {}

Flushed(m) == sureTerm[m] = term[m] /\ sureVote[m] = vote[m] /\ sureLog[m] = log[m]

\* It threw its log away for the leader's, and the file that says so isn't in place yet.
StartingOver(m) == IF start[m] = 0 THEN FALSE
                   ELSE IF Len(sureLog[m]) < start[m] THEN TRUE ELSE sureLog[m][start[m]] # log[m][start[m]]

\* Sends what was waiting for it. A flush that nobody waits for is left out: it only makes writes
\* sure to survive a power cut, and they may survive one anyway.
Flush(m) ==
  /\ heldVote[m] \/ heldHave[m] > 0 \/ StartingOver(m) \/ start[m] # sureStart[m] \/ (role[m] = "leader" /\ ~Flushed(m))
  /\ sureTerm' = [sureTerm EXCEPT ![m] = term[m]]
  /\ sureVote' = [sureVote EXCEPT ![m] = vote[m]]
  \* What's added too early goes to the old file, and is gone with it.
  /\ sureLog'  = [sureLog EXCEPT ![m] = IF StartingOver(m) THEN SubSeq(log[m], 1, start[m]) ELSE log[m]]
  /\ sureStart' = [sureStart EXCEPT ![m] = start[m]] /\ UNCHANGED <<start, copies, changes>>
  /\ given' = IF heldVote[m] THEN given \cup {[term |-> term[m], from |-> m, to |-> vote[m]]} ELSE given
  /\ have' = IF heldHave[m] > 0 THEN [have EXCEPT ![term[m]][m] = Max(@, heldHave[m])] ELSE have
  /\ asked' = IF heldVote[m] /\ vote[m] = m THEN asked \cup {[term |-> term[m], from |-> m, last |-> Spot(log[m])]} ELSE asked
  /\ heldVote' = [heldVote EXCEPT ![m] = FALSE] /\ heldHave' = [heldHave EXCEPT ![m] = 0]
  /\ UNCHANGED <<memory, offered, told, limits, seen>>

\* What can be read back if the power fails: each slot is the old one, the new one, or torn.
\* Reading stops at the first gap, or where a slot doesn't follow the one before it.
PrevOf(l, i) == TermAt(l, i - 1)
Survivors(old, new) ==
  LET top == Max(Len(old), Len(new))
      slot(f, i) == IF f[i] = "old" /\ i <= Len(old) THEN <<old[i], PrevOf(old, i)>>
                    ELSE IF f[i] = "new" /\ i <= Len(new) THEN <<new[i], PrevOf(new, i)>>
                    ELSE IF i <= Len(old) /\ i <= Len(new) /\ old[i] = new[i] THEN <<old[i], PrevOf(old, i)>>
                    ELSE <<0, 0>>
      good(f, k) == \A i \in 1..k : /\ slot(f, i)[1] # 0
                                    /\ \/ Flaw = "ignores the chain"
                                       \/ slot(f, i)[2] = (IF i = 1 THEN 0 ELSE slot(f, i - 1)[1])
      read(f) == LET k == CHOOSE k \in 0..top : good(f, k) /\ (k = top \/ ~good(f, k + 1))
                 IN  [i \in 1..k |-> slot(f, i)[1]]
  IN { read(f) : f \in [1..top -> {"old", "new", "torn"}] }

Restart(m, t, v, l, p, s) ==
  /\ term' = [term EXCEPT ![m] = Max(t, TermAt(l, Len(l)))]
  /\ vote' = [vote EXCEPT ![m] = IF TermAt(l, Len(l)) > t THEN Nobody ELSE v]
  /\ log' = [log EXCEPT ![m] = l]
  /\ promised' = [promised EXCEPT ![m] = p]
  /\ role' = [role EXCEPT ![m] = "follower"]
  /\ heldVote' = [heldVote EXCEPT ![m] = FALSE] /\ heldHave' = [heldHave EXCEPT ![m] = 0]
  /\ sureTerm' = [sureTerm EXCEPT ![m] = t] /\ sureVote' = [sureVote EXCEPT ![m] = v]
  /\ sureLog' = [sureLog EXCEPT ![m] = l]
  /\ start' = [start EXCEPT ![m] = s] /\ sureStart' = [sureStart EXCEPT ![m] = s]
  /\ UNCHANGED <<net, seen, copies, changes>>

PowerCut(m) ==
  /\ crashes < MaxCrashes /\ crashes' = crashes + 1 /\ UNCHANGED damage
  /\ \E tv \in {<<sureTerm[m], sureVote[m]>>, <<term[m], vote[m]>>} :
       \* The new file takes the place of the old one in one step, after everything else.
       \/ start[m] # sureStart[m] /\ Restart(m, term[m], vote[m], log[m], promised[m], start[m])
       \/ \E l \in IF ~StartingOver(m) THEN Survivors(sureLog[m], log[m])
                  ELSE {sureLog[m]} :
            Restart(m, tv[1], tv[2], l, promised[m], sureStart[m])

\* One entry that was flushed can't be read any more, so neither can what follows. The rest of the
\* disk shows how far the log went.
Rot(m) ==
  /\ damage < MaxDamage /\ damage' = damage + 1 /\ UNCHANGED crashes
  /\ \A n \in Machines : ~Damaged(n)
  /\ \E k \in sureStart[m] + 1..Len(sureLog[m]) :
       Restart(m, sureTerm[m], sureVote[m], SubSeq(sureLog[m], 1, k - 1),
               IF Before(promised[m], Spot(sureLog[m])) THEN Spot(sureLog[m]) ELSE promised[m],
               sureStart[m])

\* A newer term in any message ends whatever a machine was doing. That isn't a step of its own: it's
\* part of the first thing the machine does in that term.
Enter(m, t) ==
  /\ term' = [term EXCEPT ![m] = t]
  /\ heldHave' = [heldHave EXCEPT ![m] = IF t > term[m] THEN 0 ELSE @]

Stand(m, t) ==
  /\ t > term[m] /\ Len(log[m]) < MaxLog /\ m \in Counts(m)
  /\ ~Damaged(m) \/ Flaw = "leads while damaged"
  /\ Enter(m, t) /\ vote' = [vote EXCEPT ![m] = m]
  /\ role' = [role EXCEPT ![m] = "candidate"]
  \* The request waits for the flush. If it didn't, a power cut could make this machine forget that
  \* it stood, stand again in the same term with a shorter log, and win with the votes it got before.
  /\ asked' = IF Flaw = "asks before flushing" THEN asked \cup {[term |-> t, from |-> m, last |-> Spot(log[m])]} ELSE asked
  /\ heldVote' = [heldVote EXCEPT ![m] = TRUE]
  /\ UNCHANGED <<log, promised, disk, given, offered, told, have, limits, seen, starts>>

Vote(m, a) ==
  /\ a.term >= term[m] /\ a.from # m
  /\ a.term > term[m] \/ vote[m] \in {Nobody, a.from} \/ Flaw = "votes twice"
  /\ ~Before(a.last, Vouched(m)) \/ Flaw = "votes for a shorter log"
  /\ Enter(m, a.term) /\ vote' = [vote EXCEPT ![m] = a.from]
  /\ role' = [role EXCEPT ![m] = IF a.term > term[m] THEN "follower" ELSE @]
  /\ IF Flaw = "sends before flushing"
     THEN given' = given \cup {[term |-> a.term, from |-> m, to |-> a.from]} /\ UNCHANGED heldVote
     ELSE heldVote' = [heldVote EXCEPT ![m] = TRUE] /\ UNCHANGED given
  /\ UNCHANGED <<log, promised, disk, asked, offered, told, have, limits, seen, starts>>

Put(m, l) == log' = [log EXCEPT ![m] = l] /\ offered' = [offered EXCEPT ![term[m]] = l]

Win(m) ==
  /\ role[m] = "candidate" /\ Majority(m, {g.from : g \in {g \in given : g.term = term[m] /\ g.to = m}})
  /\ role' = [role EXCEPT ![m] = "leader"]
  /\ leaders' = leaders \cup {<<term[m], m>>}
  /\ Put(m, Append(log[m], term[m]))
  /\ changes' = IF Spares = {} THEN changes ELSE changes \cup {<<Len(log[m]) + 1, term[m], Counts(m)>>}
  /\ UNCHANGED <<term, vote, promised, disk, helds, asked, given, told, have, limits, committed, start, sureStart, copies>>

Propose(m) ==
  /\ role[m] = "leader" /\ Len(log[m]) < MaxLog
  /\ Put(m, Append(log[m], term[m]))
  /\ \/ UNCHANGED <<copies, changes>>
     \/ /\ Copies /\ log[m] # <<>> /\ copies' = copies \cup {<<Len(log[m]) + 1, term[m]>>}
        /\ changes' = IF Spares = {} THEN changes ELSE changes \cup {<<Len(log[m]) + 1, term[m], Counts(m)>>}
  /\ UNCHANGED <<term, vote, role, promised, disk, helds, asked, given, told, have, limits, seen, start, sureStart>>

\* The old one goes before the new one counts, and each step has to be certain before the next. That the new one
\* first catches up is only so that nobody has to wait for it, so that's left out.
Change(m) ==
  /\ role[m] = "leader" /\ Len(log[m]) < MaxLog
  /\ LET now == Counts(m)
         said == SaidAt(log[m], start[m])
     IN /\ \A c \in said : c[1] <= told[term[m]] \/ Flaw = "changes before the last is certain"
        /\ told[term[m]] > 0 \/ Flaw = "changes before the last is certain"
        /\ \E new \in IF Flaw = "swaps in one step" THEN {(now \ {x}) \cup {y} : x \in now \ {m}, y \in Spares \ now}
                     ELSE IF Cardinality(now) = Cardinality(First) THEN {now \ {x} : x \in now \ {m}}
                     ELSE {now \cup {y} : y \in Spares \ now} :
             /\ Cardinality(new) >= Quorum
             /\ changes' = changes \cup {<<Len(log[m]) + 1, term[m], new>>}
  /\ Put(m, Append(log[m], term[m]))
  /\ UNCHANGED <<term, vote, role, promised, disk, helds, asked, given, told, have, limits, seen, start, sureStart, copies>>

\* A copy at `c[1]` stands for everything before that. This machine doesn't have to have it on disk, only what
\* it drops. It may know that the copy is committed later than it is, but never sooner.
Drop(m) ==
  /\ \E c \in copies :
       /\ c \in committed \/ Flaw = "drops before the copy is committed"
       /\ c[1] <= Len(log[m]) /\ log[m][c[1]] = c[2] /\ c[1] - 1 > start[m]
       /\ c[1] - 1 <= Len(sureLog[m]) /\ SubSeq(sureLog[m], 1, c[1] - 1) = SubSeq(log[m], 1, c[1] - 1)
       /\ start' = [start EXCEPT ![m] = c[1] - 1]
  /\ UNCHANGED <<memory, disk, helds, net, limits, seen, sureStart, copies, changes>>

\* The leader of `t` says that its log starts after `from`, and this one doesn't have what comes before.
StartOver(m, t, from) ==
  /\ t >= term[m] /\ (t > term[m] \/ role[m] # "leader") /\ ~StartingOver(m)
  /\ \E c \in copies : c[1] = from + 1 /\ (c \in committed \/ Flaw = "drops before the copy is committed")
                       /\ Len(offered[t]) >= c[1] /\ offered[t][c[1]] = c[2]
  /\ from >= start[m] /\ (IF from > Len(log[m]) THEN TRUE ELSE TermAt(log[m], from) # TermAt(offered[t], from))
  /\ log' = [log EXCEPT ![m] = SubSeq(offered[t], 1, from)]
  /\ start' = [start EXCEPT ![m] = from]
  /\ term' = [term EXCEPT ![m] = t]
  /\ vote' = [vote EXCEPT ![m] = IF t > term[m] THEN Nobody ELSE @]
  /\ heldVote' = [heldVote EXCEPT ![m] = IF t > term[m] THEN FALSE ELSE @]
  /\ heldHave' = [heldHave EXCEPT ![m] = 0]
  /\ role' = [role EXCEPT ![m] = "follower"]
  /\ UNCHANGED <<promised, disk, net, limits, seen, sureStart, copies, changes>>

\* Receives the piece of the leader's log after `from`, up to `upto`, and how much is committed.
Take(m, t, from, upto) ==
  /\ ~StartingOver(m) \/ Flaw = "goes on before it has started over"
  /\ t >= term[m] /\ (t > term[m] \/ role[m] # "leader")
  /\ LET lead == offered[t] IN
     /\ lead # <<>> /\ upto <= Len(lead)
     /\ from <= Len(log[m]) /\ TermAt(log[m], from) = TermAt(lead, from)
     /\ LET piece == SubSeq(lead, from + 1, upto)
            same == \A i \in from + 1..Min(upto, Len(log[m])) : log[m][i] = lead[i]
            new  == IF same /\ Len(log[m]) >= upto THEN log[m] ELSE SubSeq(log[m], 1, from) \o piece
            safe == Min(told[t], IF Flaw = "trusts its unchecked tail" THEN Len(new) ELSE upto)
        IN /\ log' = [log EXCEPT ![m] = new]
           /\ committed' = committed \cup { <<i, new[i]>> : i \in 1..safe }
  /\ term' = [term EXCEPT ![m] = t]
  /\ vote' = [vote EXCEPT ![m] = IF t > term[m] THEN Nobody ELSE @]
  /\ heldVote' = [heldVote EXCEPT ![m] = IF t > term[m] THEN FALSE ELSE @]
  /\ LET before == IF t > term[m] THEN 0 ELSE heldHave[m] IN
     IF Flaw = "sends before flushing"
     THEN have' = [have EXCEPT ![t][m] = Max(@, upto)] /\ heldHave' = [heldHave EXCEPT ![m] = before]
     ELSE heldHave' = [heldHave EXCEPT ![m] = Max(before, upto)] /\ UNCHANGED have
  /\ role' = [role EXCEPT ![m] = "follower"]
  /\ UNCHANGED <<promised, disk, asked, given, offered, told, limits, leaders, starts>>

\* How much of the leader's own log is flushed.
Own(m) == IF Flaw = "counts its own unflushed copy" THEN Len(log[m])
          ELSE LET same(k) == k <= Len(sureLog[m]) /\ \A i \in 1..k : sureLog[m][i] = log[m][i]
               IN CHOOSE k \in 0..Len(log[m]) : same(k) /\ (k = Len(log[m]) \/ ~same(k + 1))

Commit(m) ==
  /\ role[m] = "leader"
  /\ \E k \in told[term[m]] + 1..Len(log[m]) :
       /\ Majority(m, {n \in Machines : IF n = m THEN Own(m) >= k ELSE have[term[m]][n] >= k})
       /\ log[m][k] = term[m] \/ Flaw = "commits an older term's entry"
       /\ told' = [told EXCEPT ![term[m]] = k]
       /\ committed' = committed \cup { <<i, log[m][i]>> : i \in 1..k }
  /\ UNCHANGED <<term, vote, role, log, promised, disk, helds, asked, given, offered, have, limits, leaders, starts>>

Next == \E m \in Machines :
  \/ Flush(m) \/ PowerCut(m) \/ Rot(m) \/ Win(m) \/ Propose(m) \/ Commit(m) \/ Drop(m)
  \/ Spares # {} /\ Change(m)
  \/ Copies /\ \E t \in Terms, from \in 1..MaxLog : StartOver(m, t, from)
  \/ \E t \in Terms : Stand(m, t)
  \/ \E a \in asked : Vote(m, a)
  \/ \E t \in Terms, from, upto \in 0..MaxLog : from <= upto /\ Take(m, t, from, upto)

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
OneLeaderPerTerm  == \A a, b \in leaders : a[1] = b[1] => a[2] = b[2]
\* Everyone who ever called something committed agreed on what it was.
OneHistory        == \A a, b \in committed : a[1] = b[1] => a[2] = b[2]
\* Whoever leads now, in the newest term, has everything that was ever committed.
NewestLeaderHasAll ==
  \A m \in Machines : (role[m] = "leader" /\ \A l \in leaders : l[1] <= term[m])
     => \A c \in committed : c[1] <= Len(log[m]) /\ log[m][c[1]] = c[2]
\* Whoever leads can tell the engine everything: what's gone from its log is in a copy that it has.
LeaderHasWholeCopy ==
  \A m \in Machines : (role[m] = "leader" /\ start[m] > 0)
     => \E c \in copies : c[1] = start[m] + 1 /\ Len(log[m]) >= c[1] /\ log[m][c[1]] = c[2]
Same == Permutations(First)
=============================================================================
