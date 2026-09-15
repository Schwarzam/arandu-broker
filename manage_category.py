"""
Manage alert categories.

Usage:
    python manage_alert_categories.py
"""
import requests
import adss

BASE_URL = "https://ai-scope.cbpf.br"


def make_session(token):
    s = requests.Session()
    s.headers.update({
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    })
    return s


def list_categories(s):
    resp = s.get(f"{BASE_URL}/adss/v1/alerts/categories")
    resp.raise_for_status()
    return resp.json()


def print_categories(cats):
    if not cats:
        print("  (no categories registered)")
        return
    for c in cats:
        desc = f"  — {c['description']}" if c.get("description") else ""
        print(f"  {c['name']:<20s}{desc}")


def create_category(s, name, description=""):
    resp = s.post(
        f"{BASE_URL}/adss/v1/alerts/categories",
        json={"name": name, "description": description or None},
    )
    if resp.status_code == 201:
        print(f"  Created: {name}")
    elif resp.status_code == 409:
        print(f"  Already exists: {name}")
    else:
        print(f"  Error {resp.status_code}: {resp.text}")


def delete_category(s, name):
    resp = s.delete(f"{BASE_URL}/adss/v1/alerts/categories/{name}")
    if resp.status_code == 204:
        print(f"  Deleted: {name}")
    elif resp.status_code == 404:
        print(f"  Not found: {name}")
    else:
        print(f"  Error {resp.status_code}: {resp.text}")


def manage_categories(s):
    while True:
        cats = list_categories(s)
        print("\n=== Alert categories ===")
        print_categories(cats)
        print("\n  [c] create   [d] delete   [done] finish")
        cmd = input("  > ").strip().lower()

        if cmd == "done":
            break

        elif cmd == "c":
            name = input("  Name: ").strip()
            desc = input("  Description (optional): ").strip()
            if name:
                create_category(s, name, desc)

        elif cmd == "d":
            if not cats:
                print("  Nothing to delete.")
                continue
            name = input("  Name to delete (or 'all'): ").strip()
            if name == "all":
                for c in cats:
                    delete_category(s, c["name"])
            elif name:
                delete_category(s, name)


def main():
    cl = adss.ADSSClient(
        base_url=BASE_URL,
        username="RomanTest",
        password="asdflkjh",
    )
    s = make_session(cl.auth.token)
    print(f"Logged in as: {cl.current_user.username}")
    manage_categories(s)


if __name__ == "__main__":
    main()