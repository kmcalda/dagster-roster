"""Inspect the Dagster SPA index.html structure."""
import os
import dagster_webserver

pkg_dir = os.path.dirname(dagster_webserver.__file__)
index_path = os.path.join(pkg_dir, "webapp", "build", "index.html")

with open(index_path, encoding="utf8") as f:
    html = f.read()

print("Length:", len(html))
print("Has __INSTANCE_ID__:", "__INSTANCE_ID__" in html)
print("Has __PATH_PREFIX__:", "__PATH_PREFIX__" in html)
print("Has </body>:", "</body>" in html)
print("Has <div id=", '"root">' in html)
print("Has <div id=", '"__next">' in html)

# Find __NEXT_DATA__
idx = html.find("__NEXT_DATA__")
if idx > 0:
    end = html.find("</script>", idx)
    print("\n__NEXT_DATA__ snippet:")
    print(html[max(0, idx - 50):idx + 300])

# Show the last 500 chars
print("\n\nLast 500 chars:")
print(html[-500:])
