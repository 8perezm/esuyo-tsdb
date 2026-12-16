import util
for who, pw in [("miguel", "pgpw"), ("r5_owner", "pw"), ("r5_reader", "pw"), ("r5_noaccess", "pw")]:
    print(who, util.outcome(lambda: util.pgconn(who, pw).execute("select current_user").fetchall()))
print("es r5_owner", util.outcome(lambda: util.esconn("r5_owner", "pw").execute("select current_user").fetchall()))
