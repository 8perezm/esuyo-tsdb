import faulthandler, sys, os
sys.path.insert(0, os.path.dirname(__file__))
faulthandler.dump_traceback_later(30, exit=True)
import race_roles
race_roles.main()
