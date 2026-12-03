# Patakbuhin LOCAL sa PC/phone mo (hindi sa Render): python gen_session.py
from telethon.sync import TelegramClient
from telethon.sessions import StringSession

api_id = int(input("API ID: "))
api_hash = input("API HASH: ")
with TelegramClient(StringSession(), api_id, api_hash) as c:
    print("\nSESSION STRING (ilagay sa Render as TG_SESSION):\n")
    print(c.session.save())
  
