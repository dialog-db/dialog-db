import os, shutil, subprocess, sys

# park: copy the work-in-progress files into scratch/parked and put HEAD's
# versions back; unpark: put the parked copies back.
root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
files = [
    "rust/dialog-notation/tests/fixtures/paged-query.clj",
    "rust/dialog-notation/tests/fixtures/paged-query-lists.clj",
    "rust/dialog-notation/tests/levels.rs",
]
parked = os.path.join(root, "scratch/parked")
mode = sys.argv[1]
for path in files:
    held = os.path.join(parked, path.replace("/", "__"))
    full = os.path.join(root, path)
    if mode == "park":
        os.makedirs(parked, exist_ok=True)
        if os.path.exists(held):
            sys.exit(f"{held} already parked")
        shutil.copy(full, held)
        text = subprocess.run(["git", "show", f"HEAD:{path}"], cwd=root, capture_output=True, check=True).stdout
        with open(full, "wb") as out:
            out.write(text)
    else:
        shutil.copy(held, full)
        os.remove(held)
    print(mode, path)
