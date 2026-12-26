"""The committed manifests are templates, and only deploy.sh renders them.

k8s/deploy.sh rewrites storageClassName, the registry, and the Airflow secret
key into a temp copy before applying anything. So a cluster it built holds a
StatefulSet whose volumeClaimTemplates no longer matches the file in git, and
applying that file directly fails:

    The StatefulSet "postgres-source" is invalid: spec: Forbidden: updates to
    statefulset spec for fields other than 'replicas', ... are forbidden

because volumeClaimTemplates is immutable. The error lists every field you may
change and not the one that differs, so it reads as a broken manifest rather
than a rendering step that was skipped. Reproduced against a live API server
before this guard was written, and the fix verified the same way.

Until `bash k8s/deploy.sh <component>` existed, the only way to push one
component's change was a hand-written kubectl patch. A max_connections fix sat
unapplied on a cluster for four days that way while the benchmark needing it
failed identically every run, and two of the patches written around it were
wrong (#188).

What this guards is the thing that would quietly undo it: a rewrite added to
the full deploy and not to the component path. Both call render_manifests, so
that cannot happen while every rewrite lives inside it -- which is what these
assertions check. They are structural on purpose. A test that rendered and
compared trees would prove today's output matches and still pass the day
someone adds a fourth rewrite below the function.
"""
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parents[2]
DEPLOY = ROOT / "k8s" / "deploy.sh"
LADDER = ROOT / "scripts" / "bench" / "ladder.sh"

# Every substitution the full deploy makes on its temp copy. Each must live
# inside render_manifests, or the component path silently does not do it.
REWRITES = (
    "storageClassName: ",
    "YOUR_REGISTRY/airflow-etl",
    "image: data-dashboard:latest",
    "webserverSecretKey: ",
    "class: ",
)


def text():
    return DEPLOY.read_text(encoding="utf-8")


def render_body():
    """The body of render_manifests(), by brace matching at column 0."""
    lines = text().splitlines()
    start = next(
        i for i, line in enumerate(lines)
        if line.startswith("render_manifests() {")
    )
    end = next(i for i, line in enumerate(lines[start:], start) if line == "}")
    return "\n".join(lines[start + 1:end]), start, end


def test_the_renderer_is_a_function():
    assert "render_manifests() {" in text(), (
        "render_manifests is gone. The component path and the full deploy "
        "share it so that one cannot drift from the other; inlining it again "
        "puts the rewrites back in one path only"
    )


def test_every_rewrite_lives_inside_the_renderer():
    body, start, end = render_body()
    lines = text().splitlines()
    for rewrite in REWRITES:
        outside = [
            (i + 1, line) for i, line in enumerate(lines)
            if rewrite in line
            and not (start < i < end)
            and not line.strip().startswith("#")
            and "$TMP_K8S" in line
        ]
        assert not outside, (
            f"deploy.sh rewrites {rewrite!r} on the temp copy outside "
            f"render_manifests, at line(s) {[n for n, _ in outside]}. The "
            "component path only runs what is inside that function, so this "
            "substitution would apply to a full deploy and not to "
            "`bash k8s/deploy.sh <component>` -- the two then render "
            "differently and the component apply fails on an immutable field"
        )
        assert rewrite in body, (
            f"{rewrite!r} is no longer rewritten inside render_manifests"
        )


def test_both_paths_call_the_renderer():
    calls = re.findall(r"^\s*render_manifests\s*$", text(), re.M)
    assert len(calls) >= 2, (
        f"render_manifests is called {len(calls)} time(s); the full deploy "
        "and the single-component path should each call it. One call means a "
        "path is rendering some other way"
    )


def test_the_component_path_exits_before_the_full_deploy():
    """Otherwise `deploy.sh postgres-source` redeploys the whole stack."""
    body = text()
    branch = body.index('COMPONENT="${1:-}"')
    # The branch itself, not a fixed number of characters from its start: the
    # window was 3000 and adding a guard to the top of the branch pushed the
    # exit past it, failing a test about control flow for a reason that had
    # nothing to do with control flow.
    section = body[branch:body.index("Step 0: Check prerequisites", branch)]
    assert "exit 0" in section, (
        "the single-component branch does not exit, so it would fall through "
        "into the full deploy -- prompting for a registry and reapplying "
        "every component the caller did not ask for"
    )


def test_helm_only_components_are_refused_by_detection():
    """k8s/<c> holding values rather than manifests must be caught for every
    such component, not the one somebody happened to hit.

    airflow and trino are both Helm releases. A guard naming airflow left
    `deploy.sh trino` failing with "apiVersion not set, kind not set" -- a
    corrupt-manifest error for using the wrong tool.
    """
    body = text()
    branch = body.index('COMPONENT="${1:-}"')
    section = body[branch:body.index("Step 0: Check prerequisites", branch)]

    helm_only = sorted(
        d.name for d in (ROOT / "k8s").iterdir()
        if d.is_dir() and not any(
            "\nkind:" in f.read_text(encoding="utf-8").replace("\r\n", "\n")
            or f.read_text(encoding="utf-8").startswith("kind:")
            for f in d.glob("*.yaml")
        )
    )
    assert helm_only, "expected at least one Helm-values component (airflow, trino)"

    # The check has to derive the answer from the directory, not list names.
    assert 'grep -q "^kind:"' in section, (
        f"the component path must detect manifest-less directories; "
        f"{helm_only} are Helm-only today and a named list goes stale"
    )
    for name in helm_only:
        assert f'"$COMPONENT" = "{name}"' not in section, (
            f"{name} is special-cased by name -- the next Helm component added "
            f"will not be covered"
        )


def test_the_component_path_waits_for_the_roll():
    """`kubectl apply` returns before a pod is running the new spec.

    The component path used to apply, print a rollout-status command as a
    suggestion, and exit. #258 was then diagnosed three times against a
    postgres-dest still serving the old configuration -- the fix applied, the
    benchmark run seconds later, and the identical failure reported back.

    This is the path people are told to use, precisely because
    `kubectl rollout restart` does not apply a manifest they have just
    pulled. Returning early from it is how a correct fix looks broken.
    """
    body = text()
    branch = body.index('COMPONENT="${1:-}"')
    # To the start of the full deploy, not to the first `exit 0`: the branch
    # has more than one exit now, and the earliest is the nothing-to-wait-for
    # case that returns before the wait it is sitting in front of.
    section = body[branch:body.index("Step 0: Check prerequisites", branch)]
    # Not just the string: the version this replaced *printed* a rollout
    # command inside an `echo` and exited. Mentioning the wait is what it
    # did wrong, so the assertion has to be that something runs it.
    waits = [
        line for line in section.splitlines()
        if "rollout status" in line and not line.strip().startswith(("echo", "#"))
    ]
    assert waits, (
        "the single-component path no longer runs `rollout status` -- it "
        "returns once the API server has stored the spec, so whatever runs "
        "next still meets the old pod. Printing the command as a suggestion "
        "is what this replaced"
    )
    assert "kubectl get -f" in section, (
        "the path no longer derives which workloads to wait for from the "
        "manifests it applied. A hardcoded name waits for the wrong thing "
        "the first time a component grows a second workload"
    )


def test_the_mirror_schema_dir_survives_the_function_that_builds_it():
    """CH_INIT_DIR is written in one place and read in another.

    clickhouse_configmaps() rewrites the compose init SQL into a temp dir for
    the ConfigMap. The full deploy then applies that same rewritten file to the
    running server, hundreds of lines later, via `< "$CH_INIT_DIR/..."`.

    Declaring it `local` -- the obvious tidy-up when that code moved into a
    function -- empties it at the read site. The redirect becomes
    `< /01_mirror_schema.sql`, the step fails into its own `warn`, and the
    deploy continues with a mirror that has no tables.
    """
    body = text()
    assert "CH_INIT_DIR" in body, "the mirror schema step no longer names a directory"

    # Every line that mentions it, so a local declaration cannot hide in one.
    for line in body.splitlines():
        stripped = line.strip()
        if stripped.startswith("#"):
            continue
        assert not (stripped.startswith("local ") and "CH_INIT_DIR" in stripped.upper()), (
            "CH_INIT_DIR is declared local, so the full deploy's mirror-schema "
            "step reads an empty path and only warns"
        )

    # And it must still be read somewhere outside the function that sets it.
    fn_start = body.index("clickhouse_configmaps() {")
    fn_end = body.index("\n}", fn_start)
    assert "CH_INIT_DIR" in body[fn_end:], (
        "nothing outside clickhouse_configmaps reads CH_INIT_DIR -- if the "
        "mirror schema step stopped using it, this guard is stale"
    )


def test_no_step_warns_about_failing_and_then_claims_it_worked():
    """`cmd || warn ...` followed by an unconditional `ok ...` is a lie.

    Two of these shipped. The Airflow step ran `rollout status || warn "took
    too long"` and then said `ok "Airflow is ready"` on the next line, so a
    deploy whose API server never scheduled still printed "Airflow is ready".
    The dashboard push did the same: `|| warn "Push failed"` then
    `ok "Image pushed: ..."`.

    Both read as success in the scrollback, which is the whole failure mode
    this script keeps hitting. A step that tolerates failure has to put its
    `ok` inside the success branch.
    """
    lines = text().splitlines()
    for i, line in enumerate(lines[:-1]):
        stripped = line.strip()
        if stripped.startswith("#") or "|| warn" not in stripped:
            continue
        nxt = lines[i + 1].strip()
        assert not nxt.startswith("ok "), (
            f"line {i + 1} warns on failure, then line {i + 2} claims success "
            f"regardless:\n    {stripped}\n    {nxt}\n"
            "Put the ok in an if/then so it only prints when the step worked."
        )


def test_shared_config_is_applied_but_shared_secrets_are_not():
    """The component path has to refresh shared config and must not touch
    shared secrets.

    k8s/02-configmaps.yaml holds prometheus-config and etl-env, which several
    components mount. The full deploy applies it once at the start, so a
    component redeploy picked up edits to its own manifests and silently
    ignored edits to these -- `deploy.sh monitoring` against a cluster without
    it leaves prometheus in ContainerCreating on a missing ConfigMap.

    k8s/01-secrets.yaml is the opposite case: it is a template of
    placeholders. A cluster running generated secrets would have them
    overwritten by a redeploy of any component, which is a worse bug than the
    one being fixed.
    """
    body = text()
    branch = body.index('COMPONENT="${1:-}"')
    section = body[branch:body.index("Step 0: Check prerequisites", branch)]

    assert "02-configmaps.yaml" in section, (
        "the component path never applies the shared ConfigMaps, so changes "
        "to prometheus-config or etl-env need a full deploy and nothing says so"
    )
    # Not the bare string: the comment above the apply names the file in
    # order to say it is excluded. Only a line that runs something counts.
    applies_secrets = [
        line for line in section.splitlines()
        if "01-secrets.yaml" in line and not line.strip().startswith("#")
    ]
    assert not applies_secrets, (
        "the component path applies the secrets template -- redeploying any "
        f"component would overwrite generated credentials with placeholders: {applies_secrets}"
    )


def test_operator_managed_resources_are_waited_on():
    """A Kafka CR rolls; it is just not a StatefulSet.

    The wait added after #258 matched `statefulset|deployment`, so k8s/kafka
    matched nothing and the path printed "Nothing in it rolls, so there is
    nothing to wait for" -- a sentence asserting the opposite of what Strimzi
    was about to do. A config change rolls every broker, and the caller was
    told to carry on. Measured: 2s before, 36s after.
    """
    body = text()
    branch = body.index('COMPONENT="${1:-}"')
    section = body[branch:body.index("Step 0: Check prerequisites", branch)]

    assert "--for=condition=Ready" in section, (
        "the component path waits only on rollout status, so a component whose "
        "pods come from an operator reconciling a custom resource is not "
        "waited for at all"
    )
    assert "strimzi" in section, (
        "k8s/kafka holds a Kafka CR; nothing else in the component path knows "
        "how to wait for it"
    )
    # The old message was wrong, not merely thin: it asserted inertness.
    assert "Nothing in it rolls" not in section, (
        "that message claims the component does not roll. Where the script "
        "cannot tell, it should say it did not wait -- not that there was "
        "nothing to wait for"
    )


def test_the_component_path_does_not_hardcode_a_storage_class():
    """It has to match what the cluster already uses, or the apply fails.

    volumeClaimTemplates is immutable, so rendering a different class than the
    live one reproduces the exact error this path exists to remove.
    """
    body = text()
    branch = body.index('COMPONENT="${1:-}"')
    section = body[branch:body.index("render_manifests", branch)]
    assert "kubectl get pvc" in section, (
        "the component path no longer reads the StorageClass the cluster is "
        "actually using. Re-detecting the default picks a different class "
        "than the operator typed, and the apply fails on volumeClaimTemplates "
        "with the error this whole path exists to avoid"
    )


def test_the_ladder_says_how_to_fix_a_stalled_mirror():
    """It reported the symptom and the diagnosis but not the remedy.

    register_debezium_connector.sh has had the one-line restart all along;
    the abort message sent people to the status endpoint and stopped there.
    """
    text_ = LADDER.read_text(encoding="utf-8")
    assert "tasks/0/restart" in text_, (
        "ladder.sh's liveness abort no longer prints the task restart. It "
        "tells you to read the connector status, which is the diagnosis; "
        "without the restart the reader has to go and find it"
    )
    assert "SECOND" in text_ or "second" in text_, (
        "the abort no longer says which 'state' to read. The connector's is "
        "first and is almost always RUNNING -- that is exactly how a dead "
        "task gets read as a healthy pipeline"
    )


if __name__ == "__main__":
    test_the_renderer_is_a_function()
    test_every_rewrite_lives_inside_the_renderer()
    test_both_paths_call_the_renderer()
    test_the_component_path_exits_before_the_full_deploy()
    test_helm_only_components_are_refused_by_detection()
    test_the_component_path_waits_for_the_roll()
    test_the_mirror_schema_dir_survives_the_function_that_builds_it()
    test_no_step_warns_about_failing_and_then_claims_it_worked()
    test_shared_config_is_applied_but_shared_secrets_are_not()
    test_operator_managed_resources_are_waited_on()
    test_the_component_path_does_not_hardcode_a_storage_class()
    test_the_ladder_says_how_to_fix_a_stalled_mirror()
    print("single component deploy: all cases pass")
