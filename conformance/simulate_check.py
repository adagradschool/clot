"""What `simulate` promises to those who test their workflows.

    cd conformance && CLOT_ENGINE=../bin/clot PYTHONPATH=../sdk/python python3 -m unittest simulate_check"""
import dataclasses
import datetime
import inspect
import random
import threading
import time
import unittest

import clot

outside = []
DAY = datetime.timedelta(days=1)


@clot.step
def charge(item: str) -> str:
    outside.append(item)
    return f"real {item}"


@clot.step
def ship(item: str) -> None:
    outside.append(f"ship {item}")


@clot.step(once=True)
def text(to: str) -> None:
    outside.append(to)


@clot.step
def slow(ms: int) -> str:
    time.sleep(ms / 1000)
    return "slept"


approval = clot.signal("approval", bool)


@clot.workflow
def order(item: str) -> str:
    receipt = charge(item)
    if not approval.wait("3d"):
        return "cancelled"
    ship(item)
    return receipt


@clot.workflow
def naps(days: int) -> float:
    began = clot.now()
    for i in range(days):
        clot.sleep("1d")
        clot.progress(i + 1)
    return (clot.now() - began).total_seconds()


@clot.workflow
def texts(to: str) -> str:
    try:
        text(to)
    except clot.Interrupted:
        return "maybe"
    return "sure"


@clot.workflow
def waits() -> bool | None:
    return approval.wait()


@clot.workflow
def parent(n: int) -> list:
    child = clot.start(naps, "child", n)
    return list(clot.all(child.result, lambda: slow(20)))


@clot.workflow
def holds(n: int) -> int:
    with clot.lock("dune"):
        clot.sleep("1h")
        charge(str(n))
    return n


@clot.workflow
def tidy(n: int) -> str:
    try:
        return charge("a")
    finally:
        ship("b")


@clot.workflow
def mistaken() -> str:
    return charge(str(random.random()))


@dataclasses.dataclass
class Chat:
    heard: list[str]


said = clot.signal("said", str)


@clot.workflow
def chat(name: str) -> str:
    """Goes on for ever, and gets it right."""

    def hear(c: Chat):
        text = said.wait("30d")
        if text is None or text == "bye":
            return clot.done(c)
        charge(text)
        return Chat(c.heard + [text])
    all = clot.loop(Chat([name]), hear)
    ship("summary")
    return " ".join(all.heard)


@clot.workflow
def forgets() -> list:
    """What isn't in the state is gone after a checkpoint."""
    heard = []

    def hear(n: int):
        text = said.wait()
        if text == "bye":
            return clot.done(n)
        heard.append(text)
        return n + 1
    return [clot.loop(0, hear), heard]


@clot.step
def note(kind: str) -> str:
    return kind


@clot.workflow
def listed() -> list:
    """After a checkpoint, a tuple is a list, and it's one for this run as well as for all later ones."""
    def go(s: dict):
        kinds = [*s["kinds"], note(type(s["pair"]).__name__)]
        return clot.done(kinds) if len(kinds) == 4 else {"kinds": kinds, "pair": (1, 2)}
    return clot.loop({"kinds": [], "pair": []}, go)


FLOWS = [chat, forgets, listed, order, naps, texts, waits, parent, holds, tidy, mistaken]


def fails(run, *parts):
    try:
        run()
    except Exception as e:
        said = "\n".join([str(e), *getattr(e, "__notes__", ())])
        for p in parts:
            assert p in said, said
        return said
    raise AssertionError("it should fail")


class Simulate(unittest.TestCase):
    def test_days_pass_in_no_time(self):
        began, real = time.monotonic(), datetime.datetime.now(datetime.timezone.utc)

        @clot.simulate(FLOWS)
        def run(t):
            h = clot.start(naps, "n", 400)
            t.sleep("36h")
            assert h.progress() == 1
            t.sleep("48h")
            assert h.progress() == 3
            assert h.result() == 400 * 86400
            assert round((clot.now() - real) / DAY) == 400
        run()
        self.assertLess(time.monotonic() - began, 5)

    @clot.simulate(FLOWS, now=datetime.datetime(2020, 2, 28, 12, tzinfo=datetime.timezone.utc))
    def test_it_begins_when_it_should(self, t):
        self.assertEqual(clot.now().isoformat(), "2020-02-28T12:00:00+00:00")
        t.sleep("1d")
        self.assertEqual(clot.now().isoformat(), "2020-02-29T12:00:00+00:00")

    @clot.simulate(FLOWS)
    def test_a_step_does_something_else(self, t):
        outside.clear()
        did = []
        t.replace(charge, lambda item: f"fake {item}")
        t.replace(ship, did.append)
        h = clot.start(order, "o", "dune")
        t.sleep("2d")
        self.assertTrue(h.send(approval, True))
        self.assertEqual(h.result(), "fake dune")
        self.assertEqual([did, outside], [["dune"], []])
        self.assertEqual(charge("x"), "fake x")

    @clot.simulate(FLOWS, crashes=True)
    def test_no_answer_in_time(self, t):
        h = clot.start(order, "o", "dune")
        with self.assertRaises(clot.TimedOut):
            h.result("2d")
        self.assertEqual(h.result(), "cancelled")
        self.assertEqual(t.client.status("o")["status"], "done")

    def test_what_waits_for_ever_is_found(self):
        fails(clot.simulate(FLOWS)(lambda t: clot.start(waits, "w").result()), "nothing can happen any more, and w hasn't ended", 'w  waiting  signal "approval"')

    def test_what_never_works_is_found(self):
        def run(t):
            def broke(_):
                raise OSError("no money")
            t.replace(charge, broke)
            clot.start(order, "o", "dune").result()
        fails(clot.simulate(FLOWS)(run), "o fails again and again", "no money")

    @clot.simulate(FLOWS)
    def test_a_failure_and_a_mistake_say_what_they_are(self, t):
        def sold(_):
            raise clot.Failure("sold out")
        t.replace(charge, sold)
        with self.assertRaisesRegex(clot.Failure, "sold out"):
            clot.start(order, "o", "dune").result()
        with self.assertRaises(clot.Stuck):
            clot.start(mistaken, "m").result()

    def test_a_crash_finds_a_step_that_ignores_its_key(self):
        runs = []

        @clot.simulate(FLOWS, crashes=True)
        def run(t):
            runs.append(1)
            charged = []
            t.replace(charge, lambda item: charged.append(item) or "t")
            h = clot.start(order, "o", "dune")
            h.send(approval, True)
            h.result()
            assert len(charged) == 1, "charged twice"
        fails(run, "charged twice", 'This happens if it crashes right after "charge" in o')
        self.assertEqual(len(runs), 3)

    def test_a_crash_finds_nothing_if_the_key_is_used(self):
        runs = []

        @clot.simulate(FLOWS, crashes=True)
        def run(t):
            runs.append(1)
            charged, shipped = set(), []
            t.replace(charge, lambda item: charged.add(clot.key()) or "t")
            t.replace(ship, shipped.append)
            h = clot.start(order, "o", "dune")
            h.send(approval, True)
            assert h.result() == "t"
            assert len(charged) == 1 and 1 <= len(shipped) <= 2, (charged, shipped)
        run()
        self.assertEqual(len(runs), 5)

    def test_with_once_nobody_knows_after_a_crash(self):
        ends = []

        @clot.simulate(FLOWS, crashes=True)
        def run(t):
            sent = []
            t.replace(text, sent.append)
            ends.append((clot.start(texts, "t", "me").result(), len(sent)))
        run()
        self.assertEqual(ends, [("sure", 1), ("maybe", 0), ("maybe", 1)])

    def test_a_crash_doesnt_run_what_comes_finally(self):
        seen = []

        @clot.simulate(FLOWS, crashes=True)
        def run(t):
            did = []
            t.replace(charge, lambda item: did.append("charge") or "t")
            t.replace(ship, lambda item: did.append("ship"))
            clot.start(tidy, "t", 1).result()
            seen.append(" ".join(did))
        run()
        self.assertEqual(seen, ["charge ship", "charge ship", "charge charge ship", "charge ship", "charge ship ship"])

    def test_a_test_that_fails_anyway_doesnt_blame_a_crash(self):
        def run(t):
            raise ValueError("wrong")
        self.assertEqual(fails(clot.simulate(FLOWS, crashes=True)(run)), "wrong")

    @clot.simulate(FLOWS, crashes=True)
    def test_others_and_locks_with_crashes(self, t):
        seen = []
        t.replace(charge, lambda item: "" if item in seen else seen.append(item) or "")
        self.assertEqual(clot.start(parent, "p", 3).result(), [3 * 86400, "slept"])
        hs = []
        for n in (1, 2, 3):
            hs.append(clot.start(holds, f"h{n}", n))
            t.settle()
        self.assertEqual([h.result() for h in hs], [1, 2, 3])
        self.assertEqual(seen, ["1", "2", "3"])

    @clot.simulate(FLOWS, crashes=True)
    def test_a_loop_goes_on_after_every_checkpoint(self, t):
        charged = {}
        t.replace(charge, lambda item: charged.setdefault(clot.key(), item))
        t.replace(ship, lambda item: None)
        h = clot.start(chat, "c", "hi")
        for word in "abc":
            h.send(said, word)
            t.sleep("1d")
        h.send(said, "bye")
        self.assertEqual(h.result(), "hi a b c")
        self.assertEqual(sorted(charged.values()), ["a", "b", "c"])

    @clot.simulate(FLOWS)
    def test_a_loop_that_keeps_something_elsewhere_is_found(self, t):
        h = clot.start(forgets, "f")
        for word in ("a", "b", "bye"):
            h.send(said, word)
            t.settle()
        # A test that expects `["a", "b"]` fails here, long before there would be a checkpoint in production.
        self.assertEqual(h.result(), [2, []])

    @clot.simulate(FLOWS, crashes=True)
    def test_a_round_gets_what_json_makes_of_its_state(self, t):
        self.assertEqual(clot.start(listed, "d").result(), ["list"] * 4)

    @clot.simulate(FLOWS)
    def test_a_cancel(self, t):
        h = clot.start(waits, "w")
        t.settle()
        clot.get(waits, "w").cancel()
        with self.assertRaises(clot.Failure):
            h.result()

    def test_several_side_by_side(self):
        wrong = []

        def one(n):
            def run(t):
                t.replace(charge, lambda item: str(n))
                h = clot.start(order, "o", "same")
                h.send(approval, True)
                assert h.result() == str(n)
            try:
                clot.simulate(FLOWS)(run)()
            except BaseException as e:
                wrong.append(e)
        threads = [threading.Thread(target=one, args=(n,)) for n in range(5)]
        for x in threads:
            x.start()
        for x in threads:
            x.join()
        self.assertEqual(wrong, [])

    def test_others_can_still_give_arguments(self):
        @clot.simulate(FLOWS)
        def run(t, tmp_path, *, more=1):
            assert (tmp_path, more) == ("here", 2)
        self.assertEqual(str(inspect.signature(run)), "(tmp_path, *, more=1)")
        run("here", more=2)
        with self.assertRaises(TypeError):
            clot.simulate(FLOWS)(lambda: None)

    @clot.simulate(FLOWS)
    def test_only_steps_can_be_replaced(self, t):
        with self.assertRaisesRegex(TypeError, "isn't a step"):
            t.replace(order, lambda item: "")
