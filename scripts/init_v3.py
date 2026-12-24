from secrets import token_hex
from pathlib import Path

if __name__ == "__main__":
    with Path("debug-logs/v3.env").open("x") as f:
        for role in ("STORE", "VIEW"):
            print(role+"_USER="+token_hex(8),role+"_PASSWORD="+token_hex(24),sep="\n",file=f)
