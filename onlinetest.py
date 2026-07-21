import tkinter as tk
from tkinter import messagebox

from google_auth_oauthlib.flow import InstalledAppFlow
import requests

# Scope (read-only access to Google Photos)
SCOPES = ["https://www.googleapis.com/auth/photoslibrary.readonly"]

# Global token
access_token = None


# ---------------------------
# LOGIN FUNCTION
# ---------------------------
def login_google():
    global access_token

    try:
        flow = InstalledAppFlow.from_client_secrets_file(
            "client_secret.json",
            SCOPES
        )

        creds = flow.run_local_server(port=0)

        access_token = creds.token

        print("Scopes:", creds.scopes)  # debug check

        messagebox.showinfo("Success", "Logged in successfully!")

    except Exception as e:
        messagebox.showerror("Error", str(e))


# ---------------------------
# FETCH DATA FUNCTION (FIXED)
# ---------------------------
def fetch_sample_data():
    global access_token

    if not access_token:
        messagebox.showwarning("Warning", "Please login first!")
        return

    # ✅ FIXED ENDPOINT
    url = "https://photoslibrary.googleapis.com/v1/mediaItems:search"

    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json"
    }

    body = {
        "pageSize": 5
    }

    try:
        response = requests.post(url, headers=headers, json=body)

        print("Status:", response.status_code)
        print("Response:", response.text)  # debug

        if response.status_code == 200:
            data = response.json()

            result_box.delete(1.0, tk.END)

            items = data.get("mediaItems", [])

            if not items:
                result_box.insert(tk.END, "No media found.\n")
                return

            for item in items:
                name = item.get("filename", "Unknown")
                time = item.get("mediaMetadata", {}).get("creationTime", "No date")

                result_box.insert(tk.END, f"{name}  →  {time}\n")

        else:
            messagebox.showerror("Error", response.text)

    except Exception as e:
        messagebox.showerror("Error", str(e))


# ---------------------------
# UI SETUP
# ---------------------------
root = tk.Tk()
root.title("Google Photos Sync Tool")
root.geometry("600x400")

title = tk.Label(root, text="Google Photos Sync Tool", font=("Arial", 16))
title.pack(pady=10)

login_btn = tk.Button(root, text="Login with Google", command=login_google, width=25)
login_btn.pack(pady=10)

fetch_btn = tk.Button(root, text="Fetch Sample Data", command=fetch_sample_data, width=25)
fetch_btn.pack(pady=10)

result_box = tk.Text(root, height=15, width=70)
result_box.pack(pady=10)

root.mainloop()