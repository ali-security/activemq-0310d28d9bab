"""Print a surefire test summary and one line per skipped test with its reason."""
import glob
import sys
import xml.etree.ElementTree as ET

totals = {"tests": 0, "failures": 0, "errors": 0, "skipped": 0}
skips = []
for module in sys.argv[1:]:
    mod = {"tests": 0, "failures": 0, "errors": 0, "skipped": 0}
    for path in sorted(glob.glob(module + "/target/surefire-reports/TEST-*.xml")):
        suite = ET.parse(path).getroot()
        for key in mod:
            mod[key] += int(suite.get(key, "0") or 0)
        for case in suite.iter("testcase"):
            sk = case.find("skipped")
            if sk is not None:
                reason = (sk.get("message") or (sk.text or "").strip() or "@Ignore / assumption (no message)")
                skips.append("%s: %s#%s -- %s" % (module, case.get("classname"), case.get("name"), reason.splitlines()[0][:200]))
    for key in totals:
        totals[key] += mod[key]
    print("MODULE %s: Tests run: %d, Failures: %d, Errors: %d, Skipped: %d, Passed: %d" % (
        module, mod["tests"], mod["failures"], mod["errors"], mod["skipped"],
        mod["tests"] - mod["failures"] - mod["errors"] - mod["skipped"]))
print("SKIPPED TESTS (%d):" % len(skips))
for line in skips:
    print("  SKIPPED " + line)
print("TOTAL: Tests run: %d, Failures: %d, Errors: %d, Skipped: %d, Passed: %d" % (
    totals["tests"], totals["failures"], totals["errors"], totals["skipped"],
    totals["tests"] - totals["failures"] - totals["errors"] - totals["skipped"]))
