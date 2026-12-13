import streamlit as st
import pandas as pd
import plotly.express as px
from datetime import datetime, date
import hashlib 
import io 
import re
import ast
import json
import math
import operator
import zipfile
import os
import base64
from html import escape as html_escape

from supabase import create_client

@st.cache_resource
def init_connection():
    url = st.secrets["SUPABASE_URL"]
    key = st.secrets["SUPABASE_KEY"]
    return create_client(url, key)

supabase = init_connection()
# Quick test to see if the bucket is accessible
try:
    buckets = supabase.storage.list_buckets()
    print("Buckets found:", buckets)
except Exception as e:
    st.error(f"Storage Error: {e}")


APP_VERSION = "27"

# --- STATIC LOGO (no dependency on a web address) ---
TEMPLATE_LOGO_B64 = "iVBORw0KGgoAAAANSUhEUgAAANwAAADcCAMAAAAshD+zAAABgFBMVEX////+/////v7+/v/+/v79/v7//f3//Pz9/f79/f38/f78/P38/Pz7/P3/+/z7+/z7+/v6+/z7+fr39/j18vPv7+/u8Pbw7e7q6uv74+bk5unc3uLa1trqy9DGzdq9wcnStrypsMHskZ2dnqKOmbGBi6CBgYF2fpLQanlxcnJhaopaWltAZqkjWKglVKIcV7AcVq4cVq0bVq0bVawbVKobU6cbUqUvUZAaUaUaUaQaUaPuN1DrHjrrHTrrHDnrGzjrGjfrFzTqEjDqDi3qCyrqCShMRkk2PFQaUKMaUKIaUKEhOIIeMn0dMn0cMXwbMHwbL3saL3soKCggICAZUKMYUKQYUKMZT6EXT6MWTJ0TSJkSQ44SN28WK3kPLF0PJXQLIXILIlMMGzMUFBQKEyELDhMHCg8HBwcEBQYCBg0EBAUEBAQEBAMDBAYEAwMDAwQDAwMDAwICAwUDAgICAgMCAgIDAgECAQABAgMBAQIBAQEBAQAAAQIBAAAAAAEAAAD68VF6AAAgNklEQVR42t2diVsaybbAe7Q1IJhLWBwFhIsoESEfzGMxIO6GAKJeYe4koIKAO88Xwo2JlzHpf/2dU9UN3Wwii9Gc70tiEJr+9Vmruuo0w0hlbJhhXhksc843/sBzkTfOOYvpFZy84jemjcjgj2nWGUinUx+fDVvgr1Q6/Zdz1oS6aYk2PMYMm52pdCrg9z8fvYHg6cJpOy3jjIxtzgbUJmc69czARICptNPUQnkKZmI2lXqeZAJfKj03ASBN2EBtzxmN4qXfmBp1N8ZYPqZ8gWcvvo8pSz3dOGNJ/+kP/ALiD6RnpZaJbP5fgo2Y5iwAifzN/MuwETpLTXcyxvDXn78MG1pmqhpVhmUaZ2qAbMFINBoDifJCf44EB0j38c3EyAgfKGfTA4mTQQCJBv0+r8ftAnHzQn72eH3+IPw6OhBGX3qOqg6Msv96w/MO+ADK7fuQPtg5zGRyuTwvuVwmc3h4kP7gg197fAG8An3XXZoapoyB5N1nsIjf43L70weHufzJ2TXXVK7PTvI5YPS7XR5fpM+A/pRzbASN0tRPNvAvAPOmDjL5k0tk+P7tc/Hqunz3o4b14658fVX8/O07YTzJZ7ZTXpfHD9ekv6ob76viIrGI1+1J7eTyyPX969X1XZXo4rRQSIIUCqfn1Rfvrq++IuLlSe4w5XF7g33j86edw6A6/Z/9skYg84LGEOzb1Sd6+oVE2G6zWsxGg/53nVaj0ep0kwaj2WK12cOJAmUvX31FwHzmwOvyRmLBPhmmAXzO0hfFRaM+JDspI1gZT/ks4bBZjLp2Y2Od0WJzJM4o4DeOuz0BPrcvGu2L6mYhy/XBKoOxgMedzuRvOe4/V0RfYZvFwBMoVSqVUimXs1WRy5XkRf4NerMtXMBPXX0GQz3JpN2eQO/qg5Ayzujf/NWzp/nd/h20RkJ2/t5m1vFYSjnbTnOsXMkj6gAQXfEa+K7zh29dvp6970+/gTH3mOQiMZ8rlTkBa7yAkzsNW4nG5GKuodHRFy9eiuTFi9HRoaEqolIlx38NVqLAC7DPk0zK5Y1GerRLC1Qn/p4iv9edzoHXFMHPzsNWPZ6sSskKVMA02kpv8MsXo0NVQPyM3or6+wKZ8TJ34O4ND52ul7IyGPO6D3LX3HdUWsJmJCqT82Bw6jyFZmp6+p8zYpmentLy0KNASH+SExM12BKovu9cOQ94PRgnOF0vcGCQB7ky9zegnTssKjw9ltcY1dfo1PTMzPzSUmh9c2tr690WFfh3c2M5tLQ0PzM9pSYfePFiiFcgXBrW7ABTuKhwt4Dn6zq0+D86mTcfu4SLvnWlAa0CaAU7Ko3X2dALojHtNGCFNhBkfX11ZTkkkuWV1bX1DQDeXCWE1EhHef3BX0YbeN8V4OXSLn+sS7p/v2G6DJaRqDuauSQGmbSBpympn1Ey9fQM4dpYByggWV1rkFXghd+tAeJmaIkCDvF8SjDPSVuSaO8y98Ed6TbvdQkX83oOIUISNF1VaaMviMrmlza2NtdXiILuk1UgXIe3h+ZnpsgRhgT1aa1J8gVnh15v7BHhokHXQR4S0g+uYJsENF5pQ6iz+dDm1sZqaPl+rhogXAfwypUlwkfVxwKeDo0TImf+wBWIPhZczOvLXHNfilzJbqihwV9gjZtb68sPARNpcG1zKzQ/rRbj6e3n3KcyV874PbFHgYtEXAfUIsNmMZp6Zml9a6MrsqoC1zc3ifqIfRM8Y5h81cmBKxgdPFzM583AtfzCJa3g+lW0qZkliH2hrskE/S1voPowmwh44Hq3Ze4204XnPRQu5k6Bt0EN6Zhk5PIaWgiVttYHWQ2tbW0g3ijBg+/Q2Yny8ml3bKBwYJKHZ9xtiUtawCJp/qVo670qTay+VbBOwKORE/KCOcF9KXOXh65AZHBwUb8nQ+IXqI1aJFxdbX/RiCyvbBLtCa6ntZOvzXl9sUHBxbwf8tzdFXdqJdeTWOQQ+Fq/0Xi89fkpcvXIl1kK3NUdl095PgwG7oMbouTtJy5h5NUG13V6aWtjAGgEb20rNDNKbROUZwhzpVvu9OAhjtc5XMy1c8mVK5xdQ70N1Kad2dgMrawNSkLrW+h6RHkqRg6mWeauD12xvsMFo67DW7D7IpikvKa21eW1AcpqaHN9Rk09D8a+1nN0vIyr45n4DuGALYMZoGDm0zaobX5zI7Q2YFlefQfKG+VN05xEx8u5g5F+wgWD7hx3d4HuRk1yFNW2vLI2eAltrM/wYVPF6BOEztNhSugILhjwELbw75QNvmpmY/BqEwLLOwibL2nU1IZJ0PS+jfQLLhgEttsrzqGmGQBN8t3qytojyWoI4wqJmnKGdXDF207pOoALBv8AtgvOwbAklLxEkxxQ/G9lmhszDJkug2rMTukCwb7ARcHfboucnSGTdZABZtYeyyQFWVnbgpQ3SmZZeDpPMNgHuKiL6M1OMzeEkpnN9eW1R5bV0LslLQkrEDRtSJdzR3uHi0EOuKuywcWbf7eysvb4Ao43JdDZuSuguz+b3wcXcx0im0NgU8+/e1R3E9FtLtGgSegu7iCbx3qDi/3Pwe2PKy4sk/NsS+9Caz9JQhuhaUqnZBxAd3d4X53ZHi7qTV9CXZLQkDg5ymghTK6t/Xw6+T8g33GXB95o93BBf+CE+8QlJ5mnwAb5HOlekEJTl4A68/SDL9I1XNSd58o3p0aSu0eH1D+ZjdDRqKJkDIW/y5AQuobDQAkJzkJqrqHRl/M/mw0tE6LKKKkzzaXSfSGzDVzUc3AL424bo6a5e/7dT2cjMVPL01mxzGwbVFrDBf0fzsBrw7RWfsnMPAU2ku/UZAikgpAJQSXVxu1awxGH45I6MoGHbMtrT0JC7+b5hKDBoJL3RB8OF3MfcrefSmYSTF4w0xurq2tPhW6G0CkZ4zm4XZtc3gou4ktf/kCHU5EkMBVaX1l7KrKySRMCul3x7rp1tmsFh0Z5zYVZnFQYGlUvbS6vPR249ZAQMsPEMCMPgyNGWTo3MtTh5p9GMBGFzJc4eJWz+sJNubVhNofDSFk1ShjAbS2vPSlBt6sZJkTM4APgYjCGu+YSMhwKgMMtr68+Lbiq2ympYbZQXVO4qPfg9r+lTyaMlEMvXjwph+PhNpa0o8QwMWL+2G6eD5rDefKQH+2CUT4thxNy+TxvmDY41RNvsFO46B+H3Jebwu9yapTra6tPD25tmRomK9cmK+UWVVgzuKDvBAzZStP36BM0St4wSRmmxJjCnUXfdgaHaeBTJaFCxT1RoxRHTCXzHlTRNB009blTGKFaUHGjQ1CarK49VZnCO+dKxsyVfpx98Ac7gEPFXXPvycQCprifoLhVkJWq4P/axRRMB1dNVddEc/6TquKY6cfTG+AsC+vC1tc3RAL/XVsVfrnaEFNAdZUvHKjufrgoVRw/azI/+GhCF4Gt4Eq3Tbqiby0UWpJIKLSK6+DebW1ubqyvLgvrrpY3l8iSh5aqa4ALequKg4HO5spgsULL5LQBaQ3XKM7PzPxzenpqakqr5hehDo2+VGu1U1PT09MzdHnjxhZZMYfXY3lLUB1X4k7u11zUsw1sCSVR3NCA0gAu2QuBrpBqgyy8nAGil0wHop6a/ie/1nEDZ1TIUio5qK4IuS56H5wbixMrFieouOVBaGtljV9rCVT/FNaTCquGcf3z6BAK/yIRukpaWHPKMFO4mnNta/MdUZ2KsTQdk9fBRXwH5QpX0LJYnLxc2gwtr/bVCIm2NlfEq2TpiuEXohXd7WQIrwBdX/xyamY+RDI5y2qS3M3tgTfSFg5n8y5oVTnETC2FyLrJldX++BZgrUuwhsgS7o6g6hl5Qu30FJwoqTAvGuf56s3y7Qn33ws6RkXtg/I36cLQ1R5DxnqIYGnFWExPMiSsHEan059VvjdkAylc1LMDnhkW2IboWuWlEAJiCF59CBUa4QYNGSRi9A9LrEF6KCWZ56sPKVK4mIuEE1ZVXfo/yrvv0tI6SUEroRaLlvkoSKBW+OXZ6zwWz9JXLKkoWQsE+Xw7uKA/dfmdK+gYVmLdQ/xqcyBc3ZQsN18mQlecIxJJxFu4DJhSaZna5oEBYfGbLhgIKZXLtHS+QQKHA7mrvx2MstF9R4Us02SjAP0JmLGwmJ8RUzFdh4wHCrkhWT+sk8DFyHyepWqVde5bzTJqYYvHPJHqLo8p7cumm1keQbBKKXP5P6It4fwfzuqtsoGwujulzTsek0psl3/XzYOJ4TBWXnGNVtmEgN9W9YIK/+Pooxhga7u8u6iLl2I4nNC7EMXKZyVKUoJJ87gYDgcEP84NQpZ7XsIyvxc47uRtC5+L+NLlr1yCYZlnKTg0KN1J6ksRHA5T+bryOQqtLyULaUVwdA7dcn88eapOZ+a+QJHSHA5djjvTk+Zf1IybS4O13yMPOVZtq65KRXYoy8m+5NaeIlfWnE6HTudv6nNBX+ryWycuxyrbfdtDr7dKJW/8ggbjkauaRTnpq+h0/ykfiO6R1+CingOS5Woup2smWvrFyuphWd09Qj6gaXosNQ/DSu0L3m6y2h3h8PtwOOywW82TdKllEzKjVVVXgYmKlBocHadaBTiWkScKTSSZeO8gG8HpVmmWmUwW2osR9/rZCs0PFraTvddykZEzSosjKe3AUQjjbl+RPllCZrCGS0lGsDW8WXchmQQTw+WgOjMLhwC4JNdSCg4zPSOAO+faC4Gzt/79eRiuvrJqW4wVtxtzpWKxRKRYLFbwXQ4TI/goMVsD2XYNfiTAyRnjzX8lw54aXATjyemk8FbUXKVUaZQb+Lobju7nIXCnlZtKO6FwlYtmx4KDlfAMhWsKQ+owx92UbqT8lVKR44o2eTUg6K3hU7wCF5UaHMtoMaL4mgUUUjUnRmrBR57gblpd7QpczSTORiAcV+lEc8WWx4Izr9B7SnDxk1zxpvm7KlxYg77Aqq0ObAVQglduRJqDf99z3y5TtZsGVTisTz5z4ap9tIfDfepcwcDK+wCH53lD7pix8skEbpVrcRHOSVEPyuXJQCRwuKbof8U1ShUOg6W4PrkXDidb5BDC+gHH3dycGyGn4SJRMQ6I9HpaMUzrT6tmWwdHapT/iTbCkeLL2hLuhkhFSmdh1FK4yk2jNMJVmh3LAccyVUoiddKfi7WXShdJLYszXdVvrIOrC5dVOMwE4uKrhebErl6qoBV3rzkxSaUCwxHJu+Cg54XCKSGg78a34+VsBUdH47mmcDnutpYJ6uEukkTOOLGauHM9I4U7TzZKIxx9vcCJL14RrIZ9z5VqBw9bDDqd3mQN4/Fv8OOnDouujeYwF9yJc4HILPPcj6vaYE4Cd8MlNSq1Wq3RW5MilBu4GGK4EhdWadT1wtLioSj6FHnX7+awiA7tUpusvgCHqmbsuco5vFyiDUkwoJw3hyPBTXzLQBRQ8pCbJ0XvlMAlBGhjoebkeLXr4JqXpvVwwiUM1zSFn4XKt1I99ByjVSvlLDYSsQsNSbADhJwxtITTJDHRNaaCoO/kO+inJZyKJV2ENBDQijU4Wz2cWqo5vvKvh2NV+As1+MhNDe49nlv1GytJM9/qR6mctJuxXqA799rBsQnu+2nTIc8p5HC2JZyS/kYlt4nh5ho0x3SkOSXdzGgURSf8bELscxcO2vIH9xFUe1u0g4MfAE50678KRwsU8Rubw4lPs94soWqxS8SmafKpKpxSLtFcuCFacucJBx0SMEoVez8cDnq+iqb3BDicSf9WuwXSCk7JqmumA19hZtqmgpvf28CBWYovVMXOYJ4TBWM+0RXCdoueEXoltIPDm+Nfr9ONcDBU/XoPHBlEOsSWU9DVwVWKIrkoChO8TeCw5YlFVEaWSAqTViiQ7emQALtSTfJjnrZwDu5zuRlcmsApW8LJcWRpEsU3Er1VbTRX4VrBsRoWm9Xc1ALvTQXeK5drE9i+pqGwxu8s2Cf54rolHBaX/ye6wSqCu24HlwQ0jcVRFLHByMDUJRxeJntBXBBckJWrUKmG0UKbFDPwvQUydLgP7u7hcAnGSHpWiSqmc7qprgs4kw7KDsmxilxCi8MZOaO2nVdr/rpRFodf2CVcG7OE0wwXcRAp8q4LKEeUbD2cZChaaQrHVUhnNrF+ilyBv1UNfxlRp1BvNQDeYF6FUYGh+GCzbBdQ6BmI/wdX3aFh2XsGq6dN4WoVP3+GJS5pqk5vKMk4u0DfVpSMHSrFG3SElnAtA0rbVEAHwpL/nNvIUevgiqcSSTaHk+gE0LiwXjT7Q6YiJy02AfCmfmDUBq55KmifxOutA06Hn65h6yqUSamwTSoUaaCAr0hYxTNbmHDU5BprTVZ74lw8dqDJpyVcqyTevvySWAbORJmF02EfXn7VZemEVcPUOiqShm0QNoXWiYzRmpCMskxt4FqWX20LZ+nZYIEuTJGy7QtnlYrMKDeDIwZQcJjZmtpIrz612ZHQMzhQwjl1vEktqhtIGmkF17pwbjvkqU6vwdlYNNIZ+q40d4Oxkm8ZKcw3k+tlIgkH6Bi8WcACn1ZuqKmuJRyOjFoPedoOVokvc9wZKYIY8Qy9BA6+ytoojSNxEiNqI7SqGObCOOgG+0hatbWXbeKMaGwKx6eRVoPVe6YZMDvNGerPhulk3tIKSqjXXNJuZmotI+n4xxw+ExIO/EnCeMCon5w0Why1OTBccwdueFMPxzImqwUdtMU0Q9sJokrlzGYiUZptuFvbunAmcl6sh6tUwmjajPTGDc7uVKqJ+4boqnR2elqSpNoKpgJjpQ5OztgSdkdY13KCqO3UHjlG09tI92qu2KA5KL/4Gxl1Nw8lQwJhPMBzCgczN4GD6/LeZrM57C2n9tpOysIxNM0b+3YFZ1aqmt1v1NVPN1fqZmVJGwV5A5yKAbSwwxJuOSnbdjq9NhLvD1zTW9NQNCYbBzycuJrF6roZnNVhdcxZwy2n09veCHkUOHgRb/E0vw9Cb4RgqwF5E5/ThsNme8EMObz5jZBmt7AgGghRoQ1cAYbcrUUIKNVjwQ8t4PCm0RyO8ool6Vw7fwvLrsaQD3AX1W+EEyP3K3XgcaY2t7Aabz4WxHcbW8Pdc+9R0JxIWsFhGTZJsji5+ShISbj5SNIZwEmSCk0F5NOtbz7W3TaGz1htNbHKWy3c0druERPWHmbxK4bWqwpwqG22hZOVutvGmGOVwo1q8bGswm1kpbrNbePGG/4/Z5kT+X6tEZv+O1DsNivpxa68b9VWuxv+jUs1VGJpc9B7hJZG4lfY+5aCyNsuymDFx1J2tFSjcZHNz9QfWVyDU+mq9otsxA7SZpHNr7086pde2PZLL0n8pReT/trLgDtewD04+Y1lZTKFQjFeE4ViTDbCduBy9kq7Bdz3L70fHBMQjSvG2nyxDH4vY7tfet9208TgqOCkawiaSYPJZLZYZgWxWMwmg35CeMMYvPu3Fomg/aaJVttdBiHDI2Pj4wKVbMJgsszOLTgXt7f3jrLZY7Fks0fb24sLc7MWE8+oGG/Q4f3bXZptVBoMlqCskQmjGaAWt/ezPMfR/t7uzk68Jjs7u/tHFPgIGGfNevpkuXHZcJ1Vtt+o1LDFrO/xGoyQx1LrTRakOsoSpv1dANrZ3d3b228iewR4Z4+8Ob742mLSEA0qqouH7t9iVr85UHxt+oDFP4bxFWI5F+OUam8HddMUqQkkXIIdVPLR4oLF+Kp2ip1sDqzf1im6Nj1hCc/OnADPWqBYRFcdU9UTog6PFufME0J10sG2TvGG3GE4Fbw2wwpFdxoE36pqi5kwINb2EWIddYslJkTA4+z2gp5hO92QK95KPaJ2bs+Z9UKWGZN1qMRhmrTYKpZ59jXBOqZG2CNWTXbj8ez2xPBwp1upxZvgFYwZnGLbOWcxaGqZdJwUDOxwPRA7Ihsjv61eAo3eRLVFrbCfWILEj8njYjvcBC9pXzAicx7F8dT2IctYTHpNPdCIDKV+X8crkrRe05AxKCyquqNFDV7mTtsXiBtPgOqyO3u7EJ/Ixd+hmZQUDJpX0tshrzQTegNUFjQR71OqfvhWJ4rruPGEpGWIjHVmd3j3xVRKMmk2ux/fXgRxOp0LKE4n/Gd7O85XFpiHKdUAsajisouvMNZ13jJE3OxljDFldyWZFAuGPSgYsGQQC7ywT/IwScT7jyM7WTOvuE6bvUja9IwxC8fxZgXD3i7KDhHy497eYyGJ2BbIZNaD2vSIGizJhg17+49+1p3KkQHhHtRgSdIaS8HMNlPdU5D4MX3i+wNbY4mamrEyzeLR7lNkwzQgYx/c1EzSjk4aU54SHESTsS7a0UkaCSqY10/RMOPHr4lRPriRoKQFJCub2H56hglGOYFG2UULSEnzzidpmLtZ+jD0Lpp3StuuKpi5p2aYGCnHmS7brkoa5rJj6kVahT0ZtqxToRjutmGutNWxjDHEn5Lb7R5t0xttXbY6ljapxuHB04Hb2wOHUzBCb/gumlRL24uPP6VCBQc640wv7cXrGsOPP51sFz+eI2y9NIaXtvSHMsyZjT8NtgUWg0lvLf2lD2OQMROLT4Eunl3U8LvWenkYQ91jNMYYw/bRzhNgm+ADZW+P0ah7AIriCdABm54foPb6AJS6R9coGFP859LFs5DgFEx/Hl1T99Ch8Z9MB3ozELa+PHSo/nFRQLf986IKsUkF07fHRQUCHyQP+hoHv/tZdPHjxUnK1q8HfdU/ok3B6Bd/TjaPHzsnamz9eUQbfbiemG7CeRx/9Amx3d3j169InOzrw/XqH4s4xrx6fbz3yGX0zlF2lhkeYfr+WET+gZZXwgMtZb8xs9mj+OOGkh0LQ24f9f2BlvQxq7VHkbJjjPkxw8rezjGkgHF+EXSfH0WKdH/Qh8jq6JK+cUbvfDTT3Dk6fq0hoWQgD5FtfPyvgpE9kmnuxbNxC0MXuA7m8b+ND26WDTOmxePdgStvZ//YaaDuNrAHNzc+cvs3yAlz2exgk8LuTnZ3lqEmOcBHbgcaH5Y+xqDy9uMDtMij4wUDjJOpSVYflh4NBPoO1/CYe1bBaGbjx7sDKqXj+8eLFl5tA3/MPejO+yHPwdj8VNgdDMozLGSzOwNwvZ29493ZCWZExu+ksBRImEx5PgQGAxeI+j0QVq5pKzqWLMAB23T2H29nL3v02lBTm9ZOvjbn9T1Abw+EC0QirsMz7rbEJS0M9Ty8tObFbLaPxrkX/1f2aMEEaCyvNnOC+1LmLg9dHaaA7uBwOjOVx5yAyqPbqWUsM2wG7f2rP5FzF8IIQZPJ+C3IOjtuC+TyafeD1NYFXCDm82bKXPkLl7QKW4fQeMwLcE7x3Z4rLahH4q+raLg20prkbsvcbcbrfSjbw+HQNCFq4rUMmxma0hnFbwxjnNs+zu73wrcb389mF2f1YjRjmHzVyYErGA0MHg6jpi9zzX0pciW7QcAbg9OZsDiPjrN78d1/daMzIDuOL5g1cKmqaHr7OfcJ7CTj9zxYbV3CBaJB1wF43vUPrmCbFPBkaJ2G2UXg2995WPjcBWvMHu87UWl8GEE0na1AgmT+wBWIBh4LDpX3xyG1zaRNJ2z5ZvG8ZKbZxd3j46P9zta/kqVl2ePstnPWQK7QsNB+QgvOhl9wdtiFt/UEF4hE3dHMJfed4OmrG/+J+hiD5fXiUW15Zctly/yq5b3FOdL7ilWMVFvGTtoQrcJd5j64I9FAt3Af/d19MvrWlc6VcYMzV7Abqzv2f6N8GoNlji6MzR5hECTLzKmQBWJ7ZCXg8RFZzknmRviV3aRniAEN8qrC3ebSLn+Xagv8+w3jTHUJh1nBdQB4f1/gdlnLP2q9FmQKuqh5kq4m3TmSbhQgS/vii4sL1Z0CwlJqFtd5smbHGdHabf7A7YsFuzw7/0dnL3CBYMzrPshdE+Pku2QI+y+HBUAIonpciDk7N/d6YWHh9eu5uVlctCksTWUVwhYPOdmiaSC7jS++c2VA88YiXZ+cP+VkZtPdw6Hred3pHFzoYrna34StbsNkx6rbCJrJWG13Dkt76emt2FnjC0TIyxygRSM9nJo/PcuYU73AAR4YZyoDkfPbBW0bZ+C1IB+urr2XKeh2KsXYGN1hBdqqbawSNuAaaAfji2+QszMpV29oCGdh9F2GSzGe3+3fyV9y3H+ucLf6e9J9nPamlLP3bbul+4Z0Zhvpp31dgj/5w7cuXyzS42n96Tcww860v8fDgO8FPO50Jn/L82Gvc4u+1tdepSTt+QWRy8kmYmE7lN7Md8G6+sxxdyeZtNsT6DqMiF1uHIaBvcNhYoj63N6DzAm43rerMp7qWcJhsxh17TSnM1psjgQ2/OXKV2CNtyeZA6/bF4324YTQ5eDC/RnoiwSjES/yoX0C4Ce+8UAibLdZLWajYVKn02o0Gp1u0mA04/79cKJAmxSUr77C35d5IHN5g70rjdecAWcEnX1RHfU+4POkdnIE8PvXq+u7WqOW00KBNDgunNba5N9dX339jmAnucOUxw1kkT6dij/tHB7BRXl9gyO5Ier3uLwp0OAJEnLfv30uXl2X737U2kj8uCtfXxU/f0Ms7vokn9lOeV0ef7RvZATOhDPw/VQdb5+xCAC6/emDw1z+5Oy6eSeR67OTfO7wIO13uzy+SCwa7Oc5QDgZGyErTAypvsLxgNGAz+N2uX0f0gc7h5lMLpfnJZfLZA6B6oMPfu3xBaJ9BhMUN0Yn6GbTvsAAJBjF8/b7vAAJ4uaF/Ozx+vx4BfrPheJLz1E2KAM1zv7rTsQIfhgDifJCf44EB/eN/o9vJkb4bkpgmH/9OUC6xxZ/IMUbJZ2+Mqf9vwydH6tKRa1UGMc6xf/LsNEF0BK6X8My/YH0rFhvNGRaPqZ8z5/N9zFlqflbze9MzmdvmmCSb0yNbGT5zGwq9Zzx/P5Uem6i3iYFy0TlAZ7/eZIBmtPENNMbyeZjeL8mlU4Fnhkgni6cttMyzrTZzI6zOaZZZyCdTn18Pmx/pdLpv5yzJqal2gTbHGaYVwbLnPPN89HdG+echXRaUNS1gfl/KB0sypNNXBMAAAAASUVORK5CYII="

def _load_static_logo():
    """Logo for the login screen and sidebar. A file named login_logo.png / logo.png (also .jpg / .svg) placed next to
    this script, or in a 'static' or 'assets' folder, takes precedence; otherwise the embedded company logo is used."""
    try:
        base = os.path.dirname(os.path.abspath(__file__))
    except NameError:
        base = os.getcwd()
    mimes = {".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".svg": "image/svg+xml", ".webp": "image/webp"}
    for folder in ("", "static", "assets"):
        for name in ("login_logo", "logo"):
            for ext, mime in mimes.items():
                p = os.path.join(base, folder, name + ext)
                if os.path.isfile(p):
                    with open(p, "rb") as fh:
                        return fh.read(), mime
    return base64.b64decode(TEMPLATE_LOGO_B64), "image/png"

STATIC_LOGO_BYTES, STATIC_LOGO_MIME = _load_static_logo()
STATIC_LOGO_URI = f"data:{STATIC_LOGO_MIME};base64," + base64.b64encode(STATIC_LOGO_BYTES).decode()

main_logo = "https://tbl.com.bd/frontend/img/products/3.png"
icon_logo = "https://tbl.com.bd/frontend/img/products/3.png" 

st.logo(STATIC_LOGO_BYTES, icon_image=STATIC_LOGO_BYTES)
with st.sidebar:
    # Use st.image for more direct control
    st.image(STATIC_LOGO_BYTES, width=90)
    st.markdown("---") # Adds a nice divider line
    
# Custom CSS to define specific icon size
st.markdown(
    """
    <style>
        /* 1. Target the logo container and remove standard height restrictions */
        [data-testid="stLogo"] {
            height: 100px !important; 
            max-height: 100px !important; /* Ensure max-height isn't capping it at 48px */
            width: auto !important;
        }

        /* 2. Target the image inside the container */
        [data-testid="stLogo"] img {
            height: 100px !important; 
            width: auto !important;
            max-width: 100% !important;
            object-fit: contain; /* Prevents stretching */
        }
        
        /* 3. Adjust sidebar navigation padding to prevent the logo from overlapping items */
        [data-testid="stSidebarNav"] {
            padding-top: 120px !important; /* Increase this to match your logo height */
        }
    </style>
    """,
    unsafe_allow_html=True
)

# --- CUSTOM CSS FOR PROFESSIONAL LOOK & BUTTON NAVIGATION ---
PRIMARY_COLOR = "#007A8A"  # Dark Teal/Professional Blue-Green
SECONDARY_BACKGROUND = "#F5F5F5" # Light Gray
PEPSI_LOGO_URL = "https://tbl.com.bd/tbl/img/tbl.png"

st.markdown(f"""
<style>
/* Global Background Color */
.stApp {{
    background-color: white;
}}
/* Sidebar Background Color */
.st-emotion-cache-12fmw5b {{ /* Target sidebar container */
    background-color: {SECONDARY_BACKGROUND}; 
}}

/* 1. Target the specific radio input containers in the sidebar */
.st-emotion-cache-1xt5sqs {{ /* This targets the outer container of the radio buttons */
    padding: 0;
}}
/* 2. Style the radio option labels to look like buttons */
.st-emotion-cache-1627u5h {{ /* This targets the label wrapper for each radio option */
    padding: 0;
}}
div.stRadio > label {{
    /* Style the labels to look like buttons */
    background-color: #E0E0E0; /* Slightly darker than background for contrast */
    color: #0e1117; /* Dark text */
    border-radius: 5px; 
    border: 1px solid #ccc;
    margin: 5px 0; /* Vertical spacing between "buttons" */
    padding: 10px 15px; /* Internal padding */
    width: 100%; /* Ensure full width of the sidebar */
    transition: all 0.2s ease-in-out;
    display: block; /* Important to make the whole area clickable */
    font-weight: bold;
    cursor: pointer;
    box-shadow: 1px 1px 3px rgba(0,0,0,0.1);
}}
/* 3. Style the selected (checked) button */
div.stRadio > label:has(input:checked) {{
    background-color: {PRIMARY_COLOR}; /* Primary Teal for selected */
    color: white; 
    border-color: {PRIMARY_COLOR};
}}
/* 4. Style hover effect */
div.stRadio > label:hover:not(:has(input:checked)) {{
    background-color: #D3D3D3; /* Slightly darker gray on hover */
    border-color: #bbb;
}}
/* 5. Hide the actual radio circle input element */
div.stRadio > label > div > div > div > input[type="radio"] {{
    position: absolute; /* Take out of flow */
    opacity: 0; /* Make invisible */
}}
/* 6. Ensure the text content is centered or nicely aligned */
div.stRadio > label > div > div {{
    display: flex;
    align-items: center;
    justify-content: flex-start; /* Align text to the left */
    gap: 10px; /* Space between icon/radio element and text */
}}
/* 7. Style the app title/header */
.st-emotion-cache-10trblm {{
    color: {PRIMARY_COLOR};
    text-shadow: 1px 1px 2px rgba(0,0,0,0.1);
}}
/* Custom class for the logo to control its size */
.pepsi-logo {{
    max-width: 300px;
    height: auto;
    display: block;
    margin: 0 0 20px 0; /* Left align the image */
}}
</style>
""", unsafe_allow_html=True)
# --- END CUSTOM CSS ---
st.markdown("""
<style>
/* Section separators: a clear, tinted bar instead of a hairline */
section.main hr, [data-testid="stMain"] hr {
    height: 4px !important; border: none !important; border-radius: 4px; opacity: 1 !important;
    margin: 1.7rem 0 1.1rem 0 !important;
    background: linear-gradient(90deg, rgba(0,122,138,0.60) 0%, rgba(0,122,138,0.22) 55%, rgba(0,122,138,0) 100%) !important;
}
/* Section titles get a small coloured index tab with a light tint */
[data-testid="stMain"] [data-testid="stHeading"] h2, [data-testid="stMain"] [data-testid="stMarkdownContainer"] h2,
section.main [data-testid="stHeading"] h2 {
    border-left: 6px solid #007A8A; padding: 0.35rem 0.85rem !important; border-radius: 0 8px 8px 0;
    background: linear-gradient(90deg, rgba(0,122,138,0.13), rgba(0,122,138,0) 75%);
}
[data-testid="stMain"] [data-testid="stHeading"] h3, [data-testid="stMain"] [data-testid="stMarkdownContainer"] h3,
section.main [data-testid="stHeading"] h3 {
    border-left: 4px solid rgba(0,122,138,0.65); padding: 0.25rem 0.75rem !important; border-radius: 0 8px 8px 0;
    background: linear-gradient(90deg, rgba(0,122,138,0.08), rgba(0,122,138,0) 70%);
}
/* Chat bubbles (login summary and live popup) */
.chat-bubble { background: rgba(0,122,138,0.10); border-radius: 12px 12px 12px 3px; padding: 8px 11px; margin: 6px 0;
    font-size: 0.86rem; line-height: 1.35; word-wrap: break-word; }
.chat-from { font-weight: 700; font-size: 0.74rem; color: #007A8A; }
.chat-time { font-size: 0.68rem; opacity: 0.6; margin-left: 6px; font-weight: 400; }
.st-key-chat_popup { position: fixed; bottom: 18px; right: 18px; width: 340px; max-height: 72vh; overflow-y: auto; z-index: 1000;
    background: #ffffff; border-radius: 14px; border-top: 5px solid #007A8A; padding: 12px 14px 10px 14px;
    box-shadow: 0 10px 30px rgba(0,0,0,0.28); animation: chatIn .35s ease-out; color: #1c1c1c; }
@keyframes chatIn { from { transform: translateY(24px); opacity: 0; } to { transform: translateY(0); opacity: 1; } }
</style>
""", unsafe_allow_html=True)


# --- NEW SUPABASE CONNECTION SETUP ---
# This replaces the DB_FILE variable and init_db() calls
conn_db = st.connection("postgresql", type="sql")
from sqlalchemy import text

# --- SECURITY FUNCTIONS (Basic Hashing) ---
def make_hashes(password):
    """Returns a SHA256 hash of the password."""
    return hashlib.sha256(str.encode(password)).hexdigest()

def check_hashes(password, hashed_text):
    """Checks if the entered password matches the stored hash."""
    return make_hashes(password) == hashed_text

def init_db():
    """Initializes the SQL database with all necessary tables."""
    
    # Table 1: Budget Configuration (Cost Center)
    execute_query('''CREATE TABLE IF NOT EXISTS budget_heads (
                    id SERIAL PRIMARY KEY,
                    fiscal_year INT,
                    department TEXT,
                    cost_area TEXT,
                    total_budget REAL
                )''')
    
    # Table 2: Maintenance Notifications / Requests 
    execute_query('''CREATE TABLE IF NOT EXISTS requests (
                    id SERIAL PRIMARY KEY,
                    mn_number TEXT UNIQUE, 
                    mn_issue_date TEXT, 
                    date_logged TEXT,
                    requester TEXT,
                    cost_area TEXT,
                    estimated_cost REAL,
                    status TEXT DEFAULT 'Pending',
                    mn_particulars TEXT,
                    mn_category TEXT,
                    department TEXT,
                    location TEXT,
                    supplier_vendor TEXT,
                    supplier_type TEXT,
                    currency TEXT,
                    foreign_spare_cost REAL,
                    freight_fca_charges REAL,
                    customs_duty_rate REAL, 
                    local_cost_wo_vat_ait REAL,
                    vat_ait REAL,
                    landed_total_cost REAL,
                    date_sent_ho TEXT,
                    plant_remarks TEXT,
                    fiscal_year INT,
                    pdf_file_path TEXT
                )''')
                
    # Table 3: User Management
    execute_query('''CREATE TABLE IF NOT EXISTS users (
                    id SERIAL PRIMARY KEY,
                    username TEXT UNIQUE,
                    password_hash TEXT,
                    role TEXT -- 'administrator' or 'user'
                )''')

    # Table 4: Message Board
    execute_query('''CREATE TABLE IF NOT EXISTS messages (
                    id SERIAL PRIMARY KEY,
                    username TEXT,
                    message TEXT,
                    timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
                )''')

    # Table 4: Exchange Rate and Duty Configuration
    execute_query('''CREATE TABLE IF NOT EXISTS exchange_config (
                    key TEXT PRIMARY KEY,
                    value REAL
                )''')
                
    # Table 5: Event Log
    execute_query('''CREATE TABLE IF NOT EXISTS event_log (
                    id SERIAL PRIMARY KEY,
                    timestamp TEXT,
                    username TEXT,
                    action_type TEXT, -- e.g., 'BUDGET_UPDATE', 'USER_CREATE', 'MN_STATUS_CHANGE'
                    description TEXT
                )''')
                
    # Table 6: LC/PO and Payment Tracker
    execute_query('''
        CREATE TABLE IF NOT EXISTS lc_po_tracker (
            mn_number TEXT PRIMARY KEY,
            lc_po_nr TEXT,
            lc_po_date TEXT,
            eta_shipment_delivery TEXT,
            delivery_completed TEXT, -- 'Yes' or 'No'
            date_of_delivery TEXT,
            commercial_store_remarks TEXT,
            delay_days SERIAL,
            bill_submitted_vendor TEXT, -- Local Supplier Only field
            bill_tracking_id TEXT,
            date_bill_submit_acc TEXT,
            date_bill_submit_ho TEXT,
            bill_paid TEXT, -- 'Yes' or 'No'
            actual_lc_costing REAL, -- Foreign Supplier Only field
            FOREIGN KEY(mn_number) REFERENCES requests(mn_number)
        )
    ''')

    # Table 7: Indent Purchase Record (Main Record Header)
    execute_query('''
        CREATE TABLE IF NOT EXISTS indent_purchase_record (
            bill_no TEXT PRIMARY KEY, 
            indent_no TEXT,
            grn_no TEXT,
            supplier TEXT,
            bill_date TEXT,
            payment_mode TEXT,
            total_bill_amount REAL,
            remarks TEXT,
            fiscal_year INT
        )
    ''')

    # Table 8: Indent Goods Details (Line Items)
    execute_query('''
        CREATE TABLE IF NOT EXISTS indent_goods_details (
            id SERIAL PRIMARY KEY,
            bill_no TEXT, -- Stores the bill_no from the header table
            description TEXT,
            quantity REAL,
            unit TEXT,
            rate REAL,
            amount REAL,
            FOREIGN KEY(bill_no) REFERENCES indent_purchase_record(bill_no)
        )
    ''')

    # Updated Table 9: Independent Indent Records (Standalone)
    execute_query('''CREATE TABLE IF NOT EXISTS standalone_indents (
                    indent_id SERIAL PRIMARY KEY,
                    indent_number TEXT,
                    item_description TEXT,
                    quantity REAL,
                    unit TEXT,
                    rate REAL,
                    total_amount REAL,
                    indent_date TEXT,
                    supplier TEXT,
                    status TEXT DEFAULT 'Not Purchased',
                    fiscal_year INT,
                    needed_at TEXT
                )''')
    
    # 1. Migration: Add status column if it doesn't exist
    try:
        # PostgreSQL syntax remains similar, but use execute_query
        execute_query("ALTER TABLE standalone_indents ADD COLUMN IF NOT EXISTS status TEXT DEFAULT 'Not Purchased'")
    except Exception:
        pass # Column already exists or table doesn't exist yet

    # Initialize default configuration values if not present
    default_config = {
        'USD_rate': 110.00, 'EUR_rate': 120.00, 'GBP_rate': 130.00, 
        'INR_rate': 1.50, 'OTHER_rate': 100.00, 'CustomsDuty_pct': 0.05
    }

    # 2. Use named parameters for the configuration loop
    for k, v in default_config.items():
        # ON CONFLICT DO NOTHING is the PostgreSQL equivalent of INSERT OR IGNORE
        query = "INSERT INTO exchange_config (key, value) VALUES (:key, :val) ON CONFLICT (key) DO NOTHING"
        execute_query(query, {"key": k, "val": v})

    # Create/Update default admin user
    admin_username = 'admin'
    admin_hash = make_hashes("admin1024098")

    # 3. Check for existence using named parameters
    check_query = "SELECT COUNT(*) as count FROM users WHERE username = :user"
    user_count_df = load_data(check_query, {"user": admin_username})
    
    if user_count_df.iloc[0]['count'] == 0:
        # INSERT using named parameters
        insert_query = "INSERT INTO users (username, password_hash, role) VALUES (:user, :pw, :role)"
        execute_query(insert_query, {
            "user": admin_username, 
            "pw": admin_hash, 
            "role": 'administrator'
        })
    else:
        # UPDATE using named parameters
        update_query = "UPDATE users SET password_hash = :pw WHERE username = :user"
        execute_query(update_query, {
            "pw": admin_hash, 
            "user": admin_username
        })

    # Year-wise budgeting migration (idempotent, safe to run every session)
    migrate_to_fiscal_years()

# --- FISCAL YEAR HELPERS (fiscal year == calendar year, Jan-Dec) ---
CURRENT_YEAR = date.today().year

def get_available_years():
    """Years that have a budget or requests, plus current and next year (so next year can be set up)."""
    years = {CURRENT_YEAR, CURRENT_YEAR + 1}
    try:
        df = load_data("SELECT fiscal_year FROM budget_heads UNION SELECT fiscal_year FROM requests")
        years |= {int(y) for y in df['fiscal_year'].dropna().tolist()}
    except Exception:
        pass
    return sorted(years, reverse=True)

def migrate_to_fiscal_years():
    """One-time, idempotent migration from single-year to year-wise budgets."""
    steps = [
        "ALTER TABLE budget_heads ADD COLUMN IF NOT EXISTS fiscal_year INT",
        "ALTER TABLE requests ADD COLUMN IF NOT EXISTS fiscal_year INT",
        # existing budgets were the 2026 budgets
        "UPDATE budget_heads SET fiscal_year = 2026 WHERE fiscal_year IS NULL",
        # existing requests belong to the year they were issued
        """UPDATE requests SET fiscal_year = CASE
               WHEN mn_issue_date ~ '^[0-9]{4}-' THEN CAST(LEFT(mn_issue_date, 4) AS INTEGER)
               ELSE 2026 END
           WHERE fiscal_year IS NULL""",
        # cost_area is no longer unique on its own
        "ALTER TABLE requests DROP CONSTRAINT IF EXISTS requests_cost_area_fkey",
        "ALTER TABLE budget_heads DROP CONSTRAINT IF EXISTS budget_heads_cost_area_key",
        "CREATE UNIQUE INDEX IF NOT EXISTS budget_heads_fy_area_idx ON budget_heads (fiscal_year, cost_area)",
        "CREATE INDEX IF NOT EXISTS requests_fy_idx ON requests (fiscal_year)",
        # indents and bills are year-based too (existing rows take the year of their date)
        "ALTER TABLE standalone_indents ADD COLUMN IF NOT EXISTS fiscal_year INT",
        "ALTER TABLE indent_purchase_record ADD COLUMN IF NOT EXISTS fiscal_year INT",
        "ALTER TABLE standalone_indents ADD COLUMN IF NOT EXISTS needed_at TEXT",
        "CREATE TABLE IF NOT EXISTS app_settings (key TEXT PRIMARY KEY, value TEXT)",
        """UPDATE standalone_indents SET fiscal_year = CASE
               WHEN indent_date ~ '^[0-9]{4}-' THEN CAST(LEFT(indent_date, 4) AS INTEGER)
               ELSE 2026 END
           WHERE fiscal_year IS NULL""",
        """UPDATE indent_purchase_record SET fiscal_year = CASE
               WHEN bill_date ~ '^[0-9]{4}-' THEN CAST(LEFT(bill_date, 4) AS INTEGER)
               ELSE 2026 END
           WHERE fiscal_year IS NULL""",
    ]
    for stmt in steps:
        try:
            execute_query(stmt)
        except Exception as e:
            print(f"Fiscal-year migration step skipped: {e}")

# --- DATABASE INTERACTION FUNCTIONS ---
# --- UPDATED DATABASE INTERACTION FUNCTIONS ---
def load_data(query, params=None):
    """Loads data from Supabase using Streamlit SQL connection."""
    # Note: PostgreSQL uses :name for parameters in SQLAlchemy-based connections
    return conn_db.query(query, params=params, ttl=0)


def execute_query(query, params=None):
    """Executes Write/Update queries in Supabase."""
    with conn_db.session as s:
        s.execute(text(query), params or {})
        s.commit()
        
# --- LOGGING FUNCTIONS ---
def log_event(action_type, description):
    username = st.session_state.get('username', 'SYSTEM')
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    query = "INSERT INTO event_log (timestamp, username, action_type, description) VALUES (:ts, :user, :act, :desc)"
    params = {"ts": timestamp, "user": username, "act": action_type, "desc": description}
    execute_query(query, params)
    
def get_event_logs():
    return load_data("SELECT * FROM event_log ORDER BY timestamp DESC")

# --- LANDED COST FORMULA (editable by administrators) ---
DEFAULT_LANDED_FORMULA = ("((foreign_spare_cost * (1 + customs_duty_pct)) + freight_fca_charges) * exchange_rate"
                          " + local_cost_wo_vat_ait + vat_ait")
LANDED_VARS = {
    "foreign_spare_cost": "Foreign spare cost, in the MN currency",
    "freight_fca_charges": "Freight & FCA charges, in the MN currency",
    "customs_duty_pct": "Customs duty rate from Financial Configuration (0.05 = 5%)",
    "exchange_rate": "BDT per 1 unit of the MN currency (1 for BDT)",
    "local_cost_wo_vat_ait": "Local cost without VAT & AIT, in BDT",
    "vat_ait": "VAT & AIT, in BDT",
}
_F_BIN = {ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul, ast.Div: operator.truediv,
          ast.Pow: operator.pow, ast.Mod: operator.mod, ast.FloorDiv: operator.floordiv}
_F_UNARY = {ast.UAdd: operator.pos, ast.USub: operator.neg}
_F_FUNCS = {"min": min, "max": max, "abs": abs, "round": round}

def eval_formula(expr, values):
    """Evaluate an arithmetic formula safely (no eval/exec): numbers, known variables, + - * / // % ** and min/max/abs/round."""
    expr = (expr or "").strip()
    if not expr:
        raise ValueError("The formula is empty.")
    if len(expr) > 500:
        raise ValueError("The formula is too long (max 500 characters).")
    try:
        tree = ast.parse(expr, mode="eval")
    except SyntaxError:
        raise ValueError("The formula has a syntax error - check brackets and operators.")

    def _ev(node):
        if isinstance(node, ast.Expression):
            return _ev(node.body)
        if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)) and not isinstance(node.value, bool):
            return node.value
        if isinstance(node, ast.Name):
            if node.id in values:
                return values[node.id]
            raise ValueError(f"Unknown variable '{node.id}'. Allowed: {', '.join(values)}")
        if isinstance(node, ast.BinOp) and type(node.op) in _F_BIN:
            left, right = _ev(node.left), _ev(node.right)
            if isinstance(node.op, ast.Pow) and abs(right) > 10:
                raise ValueError("Exponent is too large.")
            return _F_BIN[type(node.op)](left, right)
        if isinstance(node, ast.UnaryOp) and type(node.op) in _F_UNARY:
            return _F_UNARY[type(node.op)](_ev(node.operand))
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and node.func.id in _F_FUNCS and not node.keywords):
            return _F_FUNCS[node.func.id](*[_ev(a) for a in node.args])
        raise ValueError("Only numbers, the listed variables, + - * / // % ** and min/max/abs/round are allowed.")

    result = float(_ev(tree))
    if not math.isfinite(result):
        raise ValueError("The formula does not produce a finite number.")
    return result

def get_landed_formula():
    try:
        df = load_data("SELECT value FROM app_settings WHERE key = 'landed_cost_formula'")
        if not df.empty and str(df.iloc[0]['value']).strip():
            return str(df.iloc[0]['value']).strip()
    except Exception:
        pass
    return DEFAULT_LANDED_FORMULA

def compute_landed_cost(foreign_spare_cost, customs_duty_pct, freight_fca_charges, exchange_rate,
                        local_cost_wo_vat_ait, vat_ait):
    """Landed total cost (BDT) using the formula stored by the administrator (falls back to the default)."""
    vals = {"foreign_spare_cost": float(foreign_spare_cost or 0), "customs_duty_pct": float(customs_duty_pct or 0),
            "freight_fca_charges": float(freight_fca_charges or 0), "exchange_rate": float(exchange_rate or 0),
            "local_cost_wo_vat_ait": float(local_cost_wo_vat_ait or 0), "vat_ait": float(vat_ait or 0)}
    try:
        return eval_formula(get_landed_formula(), vals)
    except Exception:
        return eval_formula(DEFAULT_LANDED_FORMULA, vals)

# --- MN STATUS GROUPS ---
APPROVED_MN_STATUSES = ["Finance Approved", "PO Issued", "Completed"]
PENDING_MN_STATUSES = ["Pending", "Approved by SRPM", "Approved by AD"]

# --- INDENT FINANCIAL SUMMARY ---
def get_indent_summary(fy):
    """Indents raised / purchased / not purchased with item counts and estimated amounts for one fiscal year."""
    df = load_data("SELECT indent_number, status, total_amount FROM standalone_indents WHERE fiscal_year = :fy", {"fy": fy})
    rows = []
    if df.empty:
        df = pd.DataFrame(columns=['indent_number', 'status', 'total_amount'])
    df['total_amount'] = pd.to_numeric(df['total_amount'], errors='coerce').fillna(0)
    groups = [("Raised (all)", df),
              ("Purchased", df[df['status'] == 'Purchased']),
              ("Not Purchased", df[df['status'] != 'Purchased'])]
    for label, g in groups:
        rows.append({"Status": label, "Indents": int(g['indent_number'].nunique()),
                     "Items": int(len(g)), "Amount (BDT)": float(g['total_amount'].sum())})
    return pd.DataFrame(rows)

def save_indent_qty_changes(changes):
    """changes: list of (indent_id, new_qty, rate). Writes the approved quantity back to the indent registry."""
    done = []
    _open = load_data("SELECT indent_id FROM standalone_indents WHERE status = 'Not Purchased'")
    _open_ids = set(pd.to_numeric(_open['indent_id'], errors='coerce').dropna().astype(int)) if not _open.empty else set()
    for iid, q, rate in changes:
        if int(iid) not in _open_ids:      # already purchased/billed: the registry quantity is frozen
            continue
        execute_query(
            "UPDATE standalone_indents SET quantity = :q, total_amount = :t WHERE indent_id = :id AND status = 'Not Purchased'",
            {"q": float(q), "t": float(q) * float(rate), "id": int(iid)})
        done.append(f"#{int(iid)}={float(q):g}")
    if done:
        log_event("INDENT_QTY_UPDATE", "Approval sheet changed registry quantities: " + ", ".join(done))

# --- PRINTABLE BUDGET BALANCE SHEET ---
def collect_balance_sheet_data(fy):
    df_status, tb, ts, rem = calculate_status(fy)
    reqs = load_data("""SELECT mn_number, mn_issue_date, department, cost_area, mn_particulars, supplier_vendor, status, landed_total_cost
                        FROM requests WHERE fiscal_year = :fy ORDER BY mn_issue_date, mn_number""", {"fy": fy})
    if reqs.empty:
        reqs = pd.DataFrame(columns=['mn_number', 'mn_issue_date', 'department', 'cost_area', 'mn_particulars',
                                     'supplier_vendor', 'status', 'landed_total_cost'])
    reqs['landed_total_cost'] = pd.to_numeric(reqs['landed_total_cost'], errors='coerce').fillna(0)
    counts = reqs['status'].value_counts().reset_index()
    counts.columns = ['Status', 'Count']
    approved_amt = float(df_status['MN_approved'].sum()) if not df_status.empty else 0.0
    return {
        "df_status": df_status,
        "totals": {"budget": float(tb), "issued": float(ts), "approved": approved_amt, "remaining": float(rem)},
        "status_counts": counts,
        "approved": reqs[reqs['status'].isin(APPROVED_MN_STATUSES)],
        "pending": reqs[reqs['status'].isin(PENDING_MN_STATUSES)],
        "indent_summary": get_indent_summary(fy),
        "indent_fund": get_indent_fund(fy),
    }

@st.dialog("Printable Budget Balance Sheet", width="large")
def balance_sheet_print_dialog(fy):
    data = collect_balance_sheet_data(fy)
    if data["df_status"].empty:
        st.info(f"No budget data found for {fy}.")
        return
    t = data["totals"]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total Budget", f"{t['budget']:,.0f}")
    c2.metric("MN Issued", f"{t['issued']:,.0f}")
    c3.metric("MN Approved", f"{t['approved']:,.0f}")
    c4.metric("Remaining", f"{t['remaining']:,.0f}")
    d1, d2 = st.columns(2)
    d1.metric("Approved MNs", len(data["approved"]))
    d2.metric("Pending for Approval", len(data["pending"]))
    st.caption("The PDF contains: summary figures, budget vs. expenditure chart, MN status chart, department-wise chart, "
               "departmental breakdown with subtotals, the list of approved MNs, the list of MNs pending approval, "
               "and the indent financial summary.")
    try:
        pdf = build_balance_sheet_pdf(fy, data["df_status"], data["totals"], data["status_counts"], data["approved"],
                                      data["pending"], data["indent_summary"], data["indent_fund"],
                                      st.session_state.get('username', ''), get_logo_bytes())
        _pdf_download_button("📥 Save as PDF", pdf, f"budget_balance_sheet_{fy}.pdf")
    except ImportError:
        st.error("PDF export needs the 'reportlab' package. Add 'reportlab' to requirements.txt.")

# --- HOME PAGE TILES ---
HOME_TILES = [
    {"key": "new_mn", "title": "New MN Record Entry", "icon": ":material/note_add:",
     "desc": "Create a new Management Notification.", "page": "New Request (MN)"},
    {"key": "mn_print", "title": "MN Template & Print MN", "icon": ":material/print:",
     "desc": "Fill the comparative-statement template and print it as PDF.", "page": "MN Template & Print"},
    {"key": "new_indent", "title": "New Indent Entry", "icon": ":material/playlist_add:",
     "desc": "Add items to the indent registry.", "page": "Indent & Purchase Record",
     "section": "1. Add Items to Indent Registry"},
    {"key": "new_bill", "title": "New Bill Entry", "icon": ":material/receipt_long:",
     "desc": "Generate a purchase bill from pending indents.", "page": "Indent & Purchase Record",
     "section": "3. Generate Bill from Indent Registry"},
    {"key": "mn_status", "title": "Update MN Status", "icon": ":material/sync_alt:",
     "desc": "Move an MN through the approval workflow.", "page": "View & Filter Requests",
     "section": "Admin Tools", "roles": ["administrator"]},
    {"key": "mn_edit", "title": "Edit Existing MN Record", "icon": ":material/edit_note:",
     "desc": "Correct the details of a submitted MN.", "page": "View & Filter Requests",
     "section": "Admin Tools", "roles": ["administrator"]},
    {"key": "appr_sheet", "title": "Generate Indent Approval Sheet", "icon": ":material/fact_check:",
     "desc": "Pick pending indents, adjust quantities, export PDF.", "page": "Indent & Purchase Record",
     "section": "4. Indent Registry Status", "flag": "approval_expand"},
    {"key": "bill_summary", "title": "Generate Indent Bill Summary", "icon": ":material/summarize:",
     "desc": "Finished-indents purchase report for a period, as PDF.", "page": "Indent & Purchase Record",
     "section": "Finished Indents Report"},
    {"key": "bs_print", "title": "Generate Budget Balance Sheet", "icon": ":material/account_balance:",
     "desc": "Printable balance sheet with graphs, approved and pending MNs.", "page": "Budget Balance Sheet",
     "flag": "open_bs_print"},
]

def _go_tile(tile):
    """Button callback: remember where to go; the main script switches the page and scrolls to the section."""
    st.session_state['nav_request'] = tile['page']
    st.session_state['nav_section'] = tile.get('section')
    st.session_state['approval_expand'] = tile.get('flag') == 'approval_expand'
    if tile.get('flag') == 'open_bs_print':
        st.session_state['open_bs_print'] = True

def _prefill_mnt(mn):
    """Button callback: fill the MN template form from an existing MN."""
    r = load_data("SELECT * FROM requests WHERE mn_number = :mn", {"mn": mn})
    if r.empty:
        return
    r = r.iloc[0]
    clean = lambda v: "" if v is None or (isinstance(v, float) and pd.isna(v)) else str(v)
    st.session_state['mnt_item'] = clean(r['mn_particulars'])[:120]
    st.session_state['mnt_machine'] = clean(r['location']) or clean(r['department'])
    st.session_state['mnt_v0_name'] = clean(r['supplier_vendor'])
    st.session_state['mnt_v0_cur'] = clean(r['currency']) or "BDT"
    st.session_state['mnt_init_name'] = clean(r['requester'])
    st.session_state['mnt_init_dept'] = clean(r['department'])

# --- HTML COMPONENT HELPER ---
def _render_html(html, height):
    """Show a small HTML/JS snippet. components.html first (scripts allowed), st.iframe where it is gone."""
    try:
        import streamlit.components.v1 as components
        components.html(html, height=height)
        return
    except Exception:
        pass
    try:
        st.iframe(html, height=height)
    except Exception:
        pass

# --- PIE CHART WITH A POPUP ON EVERY SEGMENT ---
def render_pie_with_popup(counts_df, details, height=340):
    """Donut chart; clicking a segment opens a popup with the number of MNs, their total and the MN numbers."""
    import plotly.graph_objects as go
    pal = px.colors.qualitative.Pastel
    labels = [str(x) for x in counts_df['Status']]
    colors_ = {l: pal[i % len(pal)] for i, l in enumerate(labels)}
    fig = go.Figure(go.Pie(labels=labels, values=list(counts_df['Count']), hole=0.4, sort=False,
                           marker=dict(colors=[colors_[l] for l in labels]), textinfo='value+percent',
                           hovertemplate='%{label}: %{value} MN(s)<extra></extra>'))
    fig.update_layout(margin=dict(t=10, b=10, l=10, r=10), height=height - 12, paper_bgcolor='rgba(0,0,0,0)',
                      legend=dict(font=dict(size=11)))
    js = """
        var gd = document.getElementById('{plot_id}');
        var DATA = __DATA__, COLORS = __COLORS__;
        var pop = document.createElement('div');
        pop.style.cssText = 'display:none;position:fixed;top:50%;left:50%;transform:translate(-50%,-50%);width:290px;max-height:78%;' +
            'overflow:auto;background:#fff;color:#222;border-radius:12px;box-shadow:0 10px 30px rgba(0,0,0,.35);padding:14px 16px;' +
            'font-family:Arial,Helvetica,sans-serif;z-index:50;';
        document.body.appendChild(pop);
        function closePop() { pop.style.display = 'none'; }
        gd.on('plotly_click', function (ev) {
            var label = ev.points[0].label, d = DATA[label];
            if (!d) { return; }
            pop.innerHTML = '';
            pop.style.borderLeft = '8px solid ' + (COLORS[label] || '#007A8A');
            var x = document.createElement('div'); x.textContent = '\\u00d7';
            x.style.cssText = 'position:absolute;top:6px;right:12px;cursor:pointer;font-size:22px;color:#777;';
            x.onclick = closePop; pop.appendChild(x);
            var t = document.createElement('div'); t.textContent = label;
            t.style.cssText = 'font-weight:700;font-size:16px;margin-bottom:4px;'; pop.appendChild(t);
            var n = document.createElement('div');
            n.textContent = d.count + ' MN' + (d.count === 1 ? '' : 's') + '  |  BDT ' + Math.round(d.amount).toLocaleString('en-US');
            n.style.cssText = 'font-size:13px;margin-bottom:8px;color:#444;'; pop.appendChild(n);
            var w = document.createElement('div'); w.style.cssText = 'line-height:1.9;';
            d.mns.forEach(function (m) {
                var s = document.createElement('span'); s.textContent = m;
                s.style.cssText = 'display:inline-block;background:#eef3f6;border-radius:10px;padding:1px 9px;margin:2px 4px 2px 0;font-size:12px;';
                w.appendChild(s);
            });
            pop.appendChild(w);
            pop.style.display = 'block';
        });
        document.addEventListener('keydown', function (e) { if (e.key === 'Escape') { closePop(); } });
    """.replace("__DATA__", json.dumps(details)).replace("__COLORS__", json.dumps(colors_))
    html = fig.to_html(full_html=True, include_plotlyjs='cdn', post_script=js,
                       config={"displaylogo": False, "displayModeBar": False})
    _render_html(html, height)

# --- STORED PDF, SHOWN INSIDE THE PAGE (works on hosted deployments) ---
@st.cache_data(show_spinner=False, max_entries=16)
def _pdf_pages_png(pdf_bytes, scale=1.6, max_pages=40):
    import pypdfium2 as pdfium
    pdf = pdfium.PdfDocument(pdf_bytes)
    total = len(pdf)
    out = []
    for i in range(min(total, max_pages)):
        buf = io.BytesIO()
        pdf[i].render(scale=scale).to_pil().save(buf, format="PNG")
        out.append(buf.getvalue())
    return out, total

def render_pdf_inline(pdf_bytes):
    """The PDF is fetched on the server and drawn as page images, so the browser never has to open a PDF viewer frame
    (hosted deployments block those frames)."""
    try:
        pages, total = _pdf_pages_png(pdf_bytes)
    except ImportError:
        try:
            st.pdf(pdf_bytes, height=800)
            return
        except Exception:
            st.warning("Inline preview needs the 'pypdfium2' package. Add 'pypdfium2' to requirements.txt. "
                       "You can still download the file below.")
            return
    except Exception as e:
        st.warning(f"This PDF could not be previewed ({e}). You can still download it below.")
        return
    st.caption(f"{total} page(s)" + (f" - showing the first {len(pages)}" if total > len(pages) else ""))
    for png in pages:
        st.image(png)

# --- COMMUNITY MESSAGES: login summary and live chat popup ---
def get_seen_msg_id(user):
    df = load_data("SELECT value FROM app_settings WHERE key = :k", {"k": f"msg_seen:{user}"})
    try:
        return int(df.iloc[0]['value']) if not df.empty else None
    except Exception:
        return None

def set_seen_msg_id(user, mid):
    execute_query("""INSERT INTO app_settings (key, value) VALUES (:k, :v)
                     ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""", {"k": f"msg_seen:{user}", "v": str(int(mid))})

def latest_msg_id():
    df = load_data("SELECT COALESCE(MAX(id), 0) AS m FROM messages")
    return int(df.iloc[0]['m']) if not df.empty else 0

def _bubble(sender, ts, text, limit=None):
    text = str(text or "")
    if limit and len(text) > limit:
        text = text[:limit] + "..."
    return (f'<div class="chat-bubble"><div class="chat-from">{html_escape(str(sender))}'
            f'<span class="chat-time">{html_escape(str(ts)[:16])}</span></div>{html_escape(text)}</div>')

def _go_board():
    st.session_state['nav_request'] = "Message Board"

@st.dialog("📨 Messages since your last visit", width="large")
def login_messages_dialog(msgs_df, older):
    for r in msgs_df.itertuples(index=False):
        st.markdown(_bubble(r.username, r.timestamp, r.message), unsafe_allow_html=True)
    if older:
        st.caption(f"+ {older} older message(s) on the Message Board.")
    st.button("Open Message Board", on_click=_go_board, key="login_msgs_open")

def check_login_messages(user):
    """Once per login: pop up the messages posted by others since the user last looked."""
    seen = get_seen_msg_id(user)
    mx = latest_msg_id()
    st.session_state['chat_last_id'] = mx
    if seen is None:
        new = load_data("SELECT id, username, message, timestamp FROM messages WHERE username != :u ORDER BY id DESC LIMIT 5", {"u": user})
        new = new.sort_values('id') if not new.empty else new
        older = 0
    else:
        new = load_data("SELECT id, username, message, timestamp FROM messages WHERE id > :s AND username != :u ORDER BY id",
                        {"s": seen, "u": user})
        older = max(len(new) - 10, 0)
        new = new.tail(10)
    set_seen_msg_id(user, mx)
    if not new.empty:
        login_messages_dialog(new, older)

def _chat_send(me):
    txt = str(st.session_state.get('chat_reply', '')).strip()
    if txt:
        execute_query("INSERT INTO messages (username, message) VALUES (:u, :m)", {"u": me, "m": txt})
        st.session_state['chat_last_id'] = max(st.session_state.get('chat_last_id', 0), latest_msg_id())
    st.session_state['chat_reply'] = ""

@st.fragment(run_every="10s")
def chat_popup(page_name):
    """Checks for new messages every few seconds and shows them as chat bubbles at the bottom-right corner."""
    me = st.session_state.get('username')
    if not me:
        return
    last = st.session_state.get('chat_last_id')
    if last is None:
        st.session_state['chat_last_id'] = latest_msg_id()
        return
    new = load_data("SELECT id, username, message, timestamp FROM messages WHERE id > :l AND username != :u ORDER BY id",
                    {"l": last, "u": me})
    if not new.empty:
        st.session_state['chat_last_id'] = int(new['id'].max())
        pend = st.session_state.get('chat_pending', []) + new[['username', 'message', 'timestamp']].astype(str).to_dict('records')
        st.session_state['chat_pending'] = pend[-20:]
        set_seen_msg_id(me, st.session_state['chat_last_id'])
    if page_name == "Message Board":          # the board itself is on screen
        st.session_state['chat_pending'] = []
        return
    pend = st.session_state.get('chat_pending', [])
    if not pend:
        return
    with st.container(key="chat_popup"):
        st.markdown(f"**💬 {len(pend)} new message{'s' if len(pend) != 1 else ''}**")
        st.markdown("".join(_bubble(m['username'], m['timestamp'], m['message'], 240) for m in pend[-3:]), unsafe_allow_html=True)
        st.text_input("Reply", key="chat_reply", placeholder="Reply to everyone...", label_visibility="collapsed")
        b1, b2, b3 = st.columns(3)
        b1.button("Send", key="chat_send", on_click=_chat_send, args=(me,))
        if b2.button("Board", key="chat_open"):
            st.session_state['chat_pending'] = []
            st.session_state['nav_request'] = "Message Board"
            st.rerun()
        if b3.button("Dismiss", key="chat_dismiss"):
            st.session_state['chat_pending'] = []
            st.rerun(scope="fragment")

# --- INDENT FUND: budget head "Indent" under the "Maintenance" department ---
INDENT_DEPT = "Maintenance"
INDENT_AREA = "Indent"

def is_indent_head(df):
    """Boolean mask of the Indent budget head (ignores case and stray spaces)."""
    return ((df['department'].astype(str).str.strip().str.lower() == INDENT_DEPT.lower()) &
            (df['cost_area'].astype(str).str.strip().str.lower() == INDENT_AREA.lower()))

def get_indent_fund(fy):
    """Indent budget and what indent bills have used of it, for one fiscal year."""
    out = {"has_head": False, "budget": 0.0, "cash": 0.0, "cheque": 0.0,
           "other": 0.0, "spent": 0.0, "remaining": 0.0}
    b = load_data("SELECT department, cost_area, total_budget FROM budget_heads WHERE fiscal_year = :fy", {"fy": fy})
    if not b.empty:
        m = is_indent_head(b)
        if m.any():
            out["has_head"] = True
            out["budget"] = float(pd.to_numeric(b.loc[m, 'total_budget'], errors='coerce').fillna(0).sum())
    bills = load_data("SELECT payment_mode, total_bill_amount FROM indent_purchase_record WHERE fiscal_year = :fy", {"fy": fy})
    if not bills.empty:
        bills['total_bill_amount'] = pd.to_numeric(bills['total_bill_amount'], errors='coerce').fillna(0)
        mode = bills['payment_mode'].astype(str).str.strip().str.lower()
        out["cash"] = float(bills.loc[mode == 'cash', 'total_bill_amount'].sum())
        out["cheque"] = float(bills.loc[mode == 'cheque', 'total_bill_amount'].sum())
        out["spent"] = float(bills['total_bill_amount'].sum())
        out["other"] = out["spent"] - out["cash"] - out["cheque"]
    out["remaining"] = out["budget"] - out["spent"]
    return out

# --- PDF BUILDERS (reportlab) ---
def _pdf_header_flowables(logo_bytes, styles):
    """Logo (when available) followed by the application name."""
    from reportlab.platypus import Image, Paragraph, Spacer
    from reportlab.lib.utils import ImageReader
    out = []
    if logo_bytes:
        try:
            iw, ih = ImageReader(io.BytesIO(logo_bytes)).getSize()
            h = 44.0
            img = Image(io.BytesIO(logo_bytes), width=h * iw / ih, height=h)
            img.hAlign = 'LEFT'
            out += [img, Spacer(1, 4)]
        except Exception:
            pass   # unreadable logo: fall back to the text heading
    out.append(Paragraph("TBL R&amp;M Tracker", styles['Heading3']))
    return out

def _txt(v):
    """Text for a PDF cell; None / NaN become an empty string."""
    return "" if v is None or (isinstance(v, float) and pd.isna(v)) else str(v)

def _pdf_table(data, col_widths, right_cols=(), total_row=False):
    from reportlab.platypus import Table, TableStyle
    from reportlab.lib import colors
    t = Table(data, colWidths=col_widths, repeatRows=1)
    style = [
        ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#1F4E79')),
        ('TEXTCOLOR', (0, 0), (-1, 0), colors.white),
        ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'),
        ('FONTSIZE', (0, 0), (-1, -1), 8),
        ('GRID', (0, 0), (-1, -1), 0.4, colors.grey),
        ('VALIGN', (0, 0), (-1, -1), 'TOP'),
        ('ROWBACKGROUNDS', (0, 1), (-1, -1), [colors.white, colors.HexColor('#F2F6FA')]),
    ]
    for c in right_cols:
        style.append(('ALIGN', (c, 0), (c, -1), 'RIGHT'))
    if total_row:
        style += [('FONTNAME', (0, -1), (-1, -1), 'Helvetica-Bold'),
                  ('BACKGROUND', (0, -1), (-1, -1), colors.HexColor('#DDE6F0'))]
    t.setStyle(TableStyle(style))
    return t

def _pdf_footer(canvas, doc):
    from reportlab.lib.pagesizes import A4, landscape
    canvas.setFont('Helvetica', 8)
    canvas.drawRightString(landscape(A4)[0] - 36, 20, f"Page {doc.page}")

def build_indent_report_pdf(bills_df, d_from, d_to, generated_by="", logo_bytes=None):
    """Finished-indents purchase report for a date range -> PDF bytes."""
    from reportlab.lib.pagesizes import A4, landscape
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer
    from xml.sax.saxutils import escape

    styles = getSampleStyleSheet()
    cell = ParagraphStyle('cell', parent=styles['Normal'], fontSize=8, leading=10)
    df = bills_df.copy()
    df['total_bill_amount'] = pd.to_numeric(df['total_bill_amount'], errors='coerce').fillna(0)
    total = df['total_bill_amount'].sum()

    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=landscape(A4), leftMargin=36, rightMargin=36,
                            topMargin=36, bottomMargin=36, title="Finished Indents Report")
    who = f" by {escape(generated_by)}" if generated_by else ""
    story = [
        *_pdf_header_flowables(logo_bytes, styles),
        Paragraph("Finished Indents - Purchase Report", styles['Title']),
        Paragraph(f"Period: {d_from:%d %b %Y} to {d_to:%d %b %Y}", styles['Normal']),
        Paragraph(f"Generated on {datetime.now():%d %b %Y %H:%M}{who}", cell),
        Spacer(1, 12),
    ]
    data = [["SL", "Bill No", "Bill Date", "Indent No(s)", "Supplier", "Payment", "Items Purchased", "Amount (BDT)"]]
    for i, r in enumerate(df.itertuples(index=False), 1):
        data.append([
            str(i),
            Paragraph(escape(_txt(r.bill_no)), cell),
            _txt(r.bill_date),
            Paragraph(escape(_txt(r.indent_no)), cell),
            Paragraph(escape(_txt(r.supplier)), cell),
            _txt(r.payment_mode),
            Paragraph(escape(_txt(r.items)), cell),
            f"{r.total_bill_amount:,.2f}",
        ])
    data.append(["", "", "", "", "", "", "TOTAL INDENT PURCHASE", f"{total:,.2f}"])
    story.append(_pdf_table(data, [28, 70, 62, 90, 110, 62, 238, 80], right_cols=(7,), total_row=True))
    story.append(Spacer(1, 16))

    story.append(Paragraph("Summary by Payment Mode", styles['Heading4']))
    by_mode = df.groupby('payment_mode', dropna=False)['total_bill_amount'].agg(['count', 'sum']).reset_index()
    mdata = [["Payment Mode", "Bills", "Amount (BDT)"]]
    for _, m in by_mode.iterrows():
        mdata.append([_txt(m['payment_mode']) or "Unspecified", str(int(m['count'])), f"{m['sum']:,.2f}"])
    mdata.append(["TOTAL", str(len(df)), f"{total:,.2f}"])
    story.append(_pdf_table(mdata, [150, 70, 120], right_cols=(1, 2), total_row=True))
    doc.build(story, onFirstPage=_pdf_footer, onLaterPages=_pdf_footer)
    return buf.getvalue()

def build_approval_sheet_pdf(items_df, fy, fund, generated_by="", logo_bytes=None):
    """Approval sheet for indents not yet purchased -> PDF bytes."""
    from reportlab.lib.pagesizes import A4, landscape
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    from reportlab.lib import colors
    from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle
    from xml.sax.saxutils import escape

    styles = getSampleStyleSheet()
    cell = ParagraphStyle('cell', parent=styles['Normal'], fontSize=8, leading=10)
    df = items_df.copy()
    df['quantity'] = pd.to_numeric(df['quantity'], errors='coerce').fillna(0)
    df['rate'] = pd.to_numeric(df['rate'], errors='coerce').fillna(0)
    df['amount'] = df['quantity'] * df['rate']
    total = df['amount'].sum()

    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=landscape(A4), leftMargin=36, rightMargin=36,
                            topMargin=36, bottomMargin=36, title="Indent Approval Sheet")
    who = f" by {escape(generated_by)}" if generated_by else ""
    story = [
        *_pdf_header_flowables(logo_bytes, styles),
        Paragraph("Indent Approval Sheet", styles['Title']),
        Paragraph(f"Fiscal Year: {fy} &nbsp;&nbsp;|&nbsp;&nbsp; Date: {datetime.now():%d %b %Y}", styles['Normal']),
        Paragraph(f"Generated on {datetime.now():%d %b %Y %H:%M}{who}", cell),
        Spacer(1, 12),
    ]
    data = [["SL", "Indent No", "Indent Date", "Item Description", "Needed At", "Qty", "Unit", "Rate", "Est. Amount (BDT)"]]
    for i, r in enumerate(df.itertuples(index=False), 1):
        data.append([
            str(i),
            Paragraph(escape(_txt(r.indent_number)), cell),
            _txt(r.indent_date),
            Paragraph(escape(_txt(r.item_description)), cell),
            Paragraph(escape(_txt(r.needed_at)), cell),
            f"{r.quantity:g}",
            _txt(r.unit),
            f"{r.rate:,.2f}",
            f"{r.amount:,.2f}",
        ])
    data.append(["", "", "", "", "", "", "", "TOTAL", f"{total:,.2f}"])
    story.append(_pdf_table(data, [26, 72, 58, 190, 125, 40, 36, 62, 91], right_cols=(5, 7, 8), total_row=True))
    story.append(Spacer(1, 14))

    story.append(Paragraph(f"Indent Fund Position - FY {fy}", styles['Heading4']))
    after = fund['remaining'] - total
    fdata = [["Indent Budget", "Purchased So Far", "Available Balance", "This Sheet (Est.)", "Balance After Approval"],
             [f"{fund['budget']:,.2f}", f"{fund['spent']:,.2f}", f"{fund['remaining']:,.2f}",
              f"{total:,.2f}", f"{after:,.2f}"]]
    ft = _pdf_table(fdata, [130, 130, 130, 130, 140], right_cols=(0, 1, 2, 3, 4))
    ft.setStyle(TableStyle([('BACKGROUND', (0, 1), (-1, 1), colors.white),
                            ('FONTNAME', (0, 1), (-1, 1), 'Helvetica-Bold')]))
    story.append(ft)
    if after < 0:
        story.append(Spacer(1, 4))
        story.append(Paragraph("<font color='#B00020'>Note: the estimated value exceeds the available indent fund.</font>", cell))
    story.append(Spacer(1, 50))

    sig = Table([["", "", "", "", "", "", ""],
                 ["Prepared By", "", "Checked By", "", "Recommended By", "", "Approved By"]],
                colWidths=[150, 25, 150, 25, 150, 25, 150], rowHeights=[28, 14])
    sig.setStyle(TableStyle([
        ('ALIGN', (0, 0), (-1, -1), 'CENTER'), ('FONTSIZE', (0, 0), (-1, -1), 8),
        ('LINEABOVE', (0, 1), (0, 1), 0.6, colors.black), ('LINEABOVE', (2, 1), (2, 1), 0.6, colors.black),
        ('LINEABOVE', (4, 1), (4, 1), 0.6, colors.black), ('LINEABOVE', (6, 1), (6, 1), 0.6, colors.black),
    ]))
    story.append(sig)
    doc.build(story, onFirstPage=_pdf_footer, onLaterPages=_pdf_footer)
    return buf.getvalue()

# --- TEMPLATE LOGO (embedded copy of the logo in the MN template; used when the web logo cannot be fetched) ---

def get_template_logo_bytes():
    import base64
    return base64.b64decode(TEMPLATE_LOGO_B64)

# --- AMOUNT IN WORDS ---
_ONES = ["", "One", "Two", "Three", "Four", "Five", "Six", "Seven", "Eight", "Nine", "Ten", "Eleven", "Twelve",
         "Thirteen", "Fourteen", "Fifteen", "Sixteen", "Seventeen", "Eighteen", "Nineteen"]
_TENS = ["", "", "Twenty", "Thirty", "Forty", "Fifty", "Sixty", "Seventy", "Eighty", "Ninety"]

def _int_to_words(n, south_asian=True):
    if n == 0:
        return "Zero"
    scale = [(10**7, "Crore"), (10**5, "Lakh"), (10**3, "Thousand")] if south_asian else \
            [(10**9, "Billion"), (10**6, "Million"), (10**3, "Thousand")]
    out = []
    for val, name in scale:
        if n >= val:
            out.append(_int_to_words(n // val, south_asian) + " " + name)
            n %= val
    if n >= 100:
        out.append(_ONES[n // 100] + " Hundred")
        n %= 100
    if n:
        out.append(_ONES[n] if n < 20 else _TENS[n // 10] + ("-" + _ONES[n % 10] if n % 10 else ""))
    return " ".join(out)

_CUR_WORDS = {"BDT": ("Taka", "Paisa", True), "TK": ("Taka", "Paisa", True), "USD": ("US Dollar", "Cents", False),
              "EUR": ("Euro", "Cents", False), "GBP": ("Pound Sterling", "Pence", False), "INR": ("Indian Rupee", "Paise", True)}

def amount_in_words(amount, currency="BDT"):
    """e.g. 123456.5 BDT -> 'Taka One Lakh Twenty-Three Thousand Four Hundred Fifty-Six and Fifty Paisa'"""
    amount = round(float(amount or 0), 2)
    major, minor = int(amount), int(round((amount - int(amount)) * 100))
    name, sub, sa = _CUR_WORDS.get(str(currency).upper().strip(), (str(currency).upper().strip() or "Amount", "Cents", False))
    text = f"{name} {_int_to_words(major, sa)}"
    if minor:
        text += f" and {_int_to_words(minor, sa)} {sub}"
    return text

# --- MN COMPARATIVE STATEMENT ---
def compute_comparative(items, discounts, vat_pct):
    """items: list of dict(item, model, brand, origin, qty, prices=[v1, v2, oem]); discounts: [d1, d2, d3].
    Returns per-item totals and, per vendor, subtotal / discount / after-discount / VAT / grand total."""
    rows = []
    for it in items:
        qty = float(it.get("qty") or 0)
        prices = [float(p or 0) for p in it.get("prices", [0, 0, 0])]
        rows.append({**it, "qty": qty, "prices": prices, "totals": [qty * p for p in prices]})
    vendors = []
    for v in range(3):
        sub = sum(r["totals"][v] for r in rows)
        disc = float((discounts[v] if v < len(discounts) else 0) or 0)
        after = sub - disc
        vat = after * float(vat_pct or 0) / 100.0
        vendors.append({"sub": sub, "disc": disc, "after": after, "vat": vat, "grand": after + vat,
                        "quoted": any(r["prices"][v] > 0 for r in rows)})
    return {"rows": rows, "vendors": vendors}

def build_mn_template_pdf(d, logo_bytes=None):
    """Procurement Approval & Comparative Statement (landscape A4) -> PDF bytes. d: dict of the form inputs."""
    from reportlab.lib.pagesizes import A4, landscape
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    from reportlab.lib import colors
    from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, Image, KeepTogether
    from reportlab.lib.utils import ImageReader
    from xml.sax.saxutils import escape as esc

    ss = getSampleStyleSheet()
    body = ParagraphStyle('body', parent=ss['Normal'], fontName='Helvetica', fontSize=9.5, leading=13.5, spaceAfter=5)
    bold = ParagraphStyle('bold', parent=body, fontName='Helvetica-Bold')
    h1 = ParagraphStyle('h1', parent=body, fontName='Helvetica-Bold', fontSize=15, leading=18, spaceBefore=6, spaceAfter=6)
    brand = ParagraphStyle('brand', parent=body, fontName='Helvetica-Bold', fontSize=14, leading=17, spaceAfter=2)
    th = ParagraphStyle('th', parent=body, fontName='Helvetica-Bold', fontSize=7.2, leading=9, spaceAfter=0)
    td = ParagraphStyle('td', parent=body, fontSize=7.6, leading=9.6, spaceAfter=0)
    tdb = ParagraphStyle('tdb', parent=td, fontName='Helvetica-Bold')
    bullet = ParagraphStyle('bullet', parent=body, leftIndent=16, bulletIndent=4, spaceAfter=2)

    def P(t, st=body):
        return Paragraph(esc(str(t or "")), st)

    cur = [(v.get("currency") or "").strip() for v in d["vendors"]]
    vname = [(v.get("name") or "").strip() or f"Vendor {i + 1}" for i, v in enumerate(d["vendors"])]
    vname[2] = (d["vendors"][2].get("name") or "").strip() or "OEM / Reference Vendor"
    comp = compute_comparative(d["items"], d["discounts"], d["vat_pct"])

    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=landscape(A4), leftMargin=36, rightMargin=36, topMargin=30, bottomMargin=34,
                            title="Procurement Approval - Comparative Statement")
    story = []

    # letterhead: logo + company + date
    head_txt = [Paragraph("TRANSCOM BEVERAGES LIMITED", brand), Paragraph(f"Date: {esc(d['date'])}", body)]
    img = None
    if logo_bytes:
        try:
            iw, ih = ImageReader(io.BytesIO(logo_bytes)).getSize()
            img = Image(io.BytesIO(logo_bytes), width=42 * iw / ih, height=42)
        except Exception:
            img = None
    if img is not None:
        lh = Table([[img, head_txt]], colWidths=[54, 700])
        lh.setStyle(TableStyle([('VALIGN', (0, 0), (-1, -1), 'MIDDLE'), ('LEFTPADDING', (0, 0), (-1, -1), 0)]))
        story.append(lh)
    else:
        story += head_txt
    story.append(Spacer(1, 8))

    story.append(P("To"))
    story.append(Paragraph(esc(d["authority"]) + "<br/>" + esc(d["company"]), body))
    story.append(Spacer(1, 4))
    story.append(Paragraph(f"<b>Subject: Purchase of {esc(d['item_name'])} for {esc(d['machine'])}.</b>", body))
    story.append(P("Dear Sir,"))
    story.append(Paragraph(f"We require {esc(d['item_name'])} for {esc(d['machine'])}. {esc(d['justification'])}", body))
    story.append(Paragraph(
        f"To proceed, quotations were collected from {esc(d['n_suppliers'])} local/international suppliers and evaluated "
        f"against our technical requirements and {esc(d['benchmark'])} pricing. The detailed technical specifications and "
        f"price comparison are outlined below:", body))
    story.append(Paragraph("Comparative Statement", h1))

    # comparative table
    def hdr(v, kind):
        return Paragraph(esc(f"{vname[v]} - {kind} Price ({cur[v]})"), th)
    data = [[Paragraph("Sl. No.", th), Paragraph("Technical Specification", th), Paragraph("Qty", th),
             hdr(0, "Unit"), hdr(0, "Total"), hdr(1, "Unit"), hdr(1, "Total"), hdr(2, "Unit"), hdr(2, "Total")]]
    money = lambda x: f"{x:,.2f}"
    for i, r in enumerate(comp["rows"], 1):
        parts = [r["item"]]
        if r.get("model"): parts.append(f"Model: {r['model']}")
        if r.get("brand"): parts.append(f"Brand: {r['brand']}")
        if r.get("origin"): parts.append(f"Origin: {r['origin']}")
        cells = [f"{i:02d}", P(" / ".join(parts), td), f"{r['qty']:g}"]
        for v in range(3):
            if r["prices"][v] > 0:
                cells += [money(r["prices"][v]), money(r["totals"][v])]
            else:
                cells += ["-", "-"]
        data.append(cells)
    n_item_rows = len(comp["rows"])

    def total_row(label, key, strong=False):
        row = ["", Paragraph(esc(label), tdb if strong else td), ""]
        for v in range(3):
            vv = comp["vendors"][v]
            val = money(vv[key]) if vv["quoted"] else "-"
            row += ["", val]
        return row
    data.append(total_row("Sub Total", "sub", True))
    data.append(total_row("Less: Special Discount", "disc"))
    data.append(total_row("Total After Discount", "after", True))
    data.append(total_row(f"VAT ({float(d['vat_pct'] or 0):g}%)", "vat"))
    cur_set = sorted({c for c in cur if c})
    cur_lbl = cur_set[0] if len(cur_set) == 1 else "as quoted"
    data.append(total_row(f"Grand Total ({cur_lbl})", "grand", True))

    t = Table(data, colWidths=[32, 206, 36] + [83] * 6, repeatRows=1)
    first_tot = 1 + n_item_rows
    st = [
        ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#EEF2F8')),
        ('FONTSIZE', (0, 1), (-1, -1), 7.6), ('FONTNAME', (0, 1), (-1, -1), 'Helvetica'),
        ('VALIGN', (0, 0), (-1, -1), 'MIDDLE'),
        ('LINEBELOW', (0, 0), (-1, -1), 0.4, colors.HexColor('#C9D3E0')),
        ('LINEAFTER', (2, 0), (2, -1), 0.4, colors.HexColor('#C9D3E0')),
        ('LINEAFTER', (4, 0), (4, -1), 0.4, colors.HexColor('#C9D3E0')),
        ('LINEAFTER', (6, 0), (6, -1), 0.4, colors.HexColor('#C9D3E0')),
        ('ALIGN', (3, 1), (-1, -1), 'RIGHT'), ('ALIGN', (0, 1), (0, -1), 'CENTER'), ('ALIGN', (2, 1), (2, -1), 'CENTER'),
        ('TOPPADDING', (0, 0), (-1, -1), 4), ('BOTTOMPADDING', (0, 0), (-1, -1), 4),
    ]
    for rr in (first_tot, first_tot + 2, first_tot + 4):   # sub total, total after discount, grand total
        st += [('FONTNAME', (3, rr), (-1, rr), 'Helvetica-Bold'), ('BACKGROUND', (0, rr), (-1, rr), colors.HexColor('#F7F9FC'))]
    t.setStyle(TableStyle(st))
    story.append(t)
    story.append(Spacer(1, 14))

    closing = [
        Paragraph(f"Based on the comparative evaluation, we recommend selecting <b>{esc(d['selected_vendor'])}</b> for offering the "
                  f"lowest evaluated price, authentic parts, and {esc(d['warranty'])} warranty support.", body),
        Paragraph(f"<b>Total Amount in Words:</b> {esc(d['words'])} Only ({esc(d['vat_mode'])} VAT).", body),
        P("Requires your kind approval for Work Order / Purchase Order issuance."),
        Paragraph("<b>Negotiation Team Members:</b>", body),
    ]
    for name, desg in d["team"]:
        closing.append(Paragraph(esc(f"{name} – {desg}" if desg else name), bullet, bulletText="•"))
    closing.append(Spacer(1, 6))
    closing.append(P("With regards,"))
    closing.append(Spacer(1, 16))
    closing.append(Paragraph(esc(d["initiator"][0]) + "<br/>" + esc(d["initiator"][1]) + "<br/>" + esc(d["initiator"][2]), body))
    story.append(KeepTogether(closing))

    def _footer(canvas, doc_):
        canvas.setFont('Helvetica', 8)
        canvas.drawRightString(landscape(A4)[0] - 36, 18, f"Page {doc_.page}")
    doc.build(story, onFirstPage=_footer, onLaterPages=_footer)
    return buf.getvalue()

# --- PRINTABLE BUDGET BALANCE SHEET ---
def _bar_chart(categories, series, series_names, colors_, width, height, title):
    """Grouped vertical bar chart with value labels, axis labels and a legend (reportlab graphics)."""
    from reportlab.graphics.shapes import Drawing, String, Rect
    from reportlab.graphics.charts.barcharts import VerticalBarChart
    from reportlab.lib import colors
    d = Drawing(width, height)
    d.add(String(width / 2, height - 12, title, textAnchor='middle', fontName='Helvetica-Bold', fontSize=10))
    bc = VerticalBarChart()
    bc.x, bc.y, bc.width, bc.height = 62, 52, width - 80, height - 92
    bc.data = series
    top = max([max(s) for s in series] + [1])
    bc.valueAxis.valueMin, bc.valueAxis.valueMax = 0, top * 1.22
    bc.valueAxis.labelTextFormat = lambda v: f"{v:,.0f}"
    bc.valueAxis.labels.fontSize = 7
    bc.valueAxis.visibleGrid, bc.valueAxis.gridStrokeColor = 1, colors.HexColor('#E3E8EF')
    bc.categoryAxis.categoryNames = categories
    bc.categoryAxis.labels.fontSize = 7.5
    bc.categoryAxis.labels.dy = -2
    if len(categories) > 6:
        bc.categoryAxis.labels.angle, bc.categoryAxis.labels.boxAnchor, bc.categoryAxis.labels.dx = 30, 'ne', 4
    bc.barLabelFormat = lambda v: f"{v:,.0f}"
    bc.barLabels.fontSize = 6.5 if len(series) > 1 else 8
    bc.barLabels.nudge = 7
    if len(series) > 1 or len(categories) > 8:
        bc.barLabels.angle, bc.barLabels.boxAnchor, bc.barLabels.dx = 90, 'w', 0
    bc.groupSpacing = 8
    bc.barSpacing = 1
    for i, c in enumerate(colors_):
        if len(series) == 1:
            for j in range(len(categories)):
                bc.bars[(0, j)].fillColor = colors_[j % len(colors_)]
        else:
            bc.bars[i].fillColor = c
    d.add(bc)
    if len(series) > 1:
        x = 70
        for name, c in zip(series_names, colors_):
            d.add(Rect(x, 8, 9, 9, fillColor=c, strokeColor=None))
            d.add(String(x + 13, 9, name, fontName='Helvetica', fontSize=8))
            x += 20 + 5.2 * len(name)
    return d

def _pie_chart(labels, values, width, height, title):
    from reportlab.graphics.shapes import Drawing, String
    from reportlab.graphics.charts.piecharts import Pie
    from reportlab.lib import colors
    pal = ['#1F4E79', '#2E86C1', '#48C9B0', '#F4D03F', '#E67E22', '#E74C3C', '#8E44AD', '#7F8C8D']
    d = Drawing(width, height)
    d.add(String(width / 2, height - 12, title, textAnchor='middle', fontName='Helvetica-Bold', fontSize=10))
    p = Pie()
    p.x, p.y = width / 2 - 62, 26
    p.width = p.height = 124
    p.data = values
    p.labels = [f"{l} ({int(v)})" for l, v in zip(labels, values)]
    p.sideLabels = 1
    p.slices.fontSize = 8
    p.slices.strokeColor = colors.white
    p.slices.strokeWidth = 1
    for i in range(len(values)):
        p.slices[i].fillColor = colors.HexColor(pal[i % len(pal)])
    d.add(p)
    return d

def build_balance_sheet_pdf(fy, df_status, totals, status_counts, approved_df, pending_df,
                            indent_summary, indent_fund, generated_by="", logo_bytes=None):
    """Printable Budget Balance Sheet with graphs, approved and pending-for-approval MN lists -> PDF bytes."""
    from reportlab.lib.pagesizes import A4, landscape
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    from reportlab.lib import colors
    from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, PageBreak, KeepTogether
    from xml.sax.saxutils import escape

    styles = getSampleStyleSheet()
    cell = ParagraphStyle('cell', parent=styles['Normal'], fontSize=7.5, leading=9.5)
    h2 = ParagraphStyle('h2', parent=styles['Heading2'], fontSize=12, spaceBefore=8, spaceAfter=4)
    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=landscape(A4), leftMargin=36, rightMargin=36, topMargin=30, bottomMargin=34,
                            title=f"Budget Balance Sheet FY {fy}")
    who = f" by {escape(generated_by)}" if generated_by else ""
    story = [*_pdf_header_flowables(logo_bytes, styles),
             Paragraph(f"Budget Balance Sheet - FY {fy}", styles['Title']),
             Paragraph(f"Generated on {datetime.now():%d %b %Y %H:%M}{who}", cell), Spacer(1, 8)]

    tb, ts, ta, rem = totals['budget'], totals['issued'], totals['approved'], totals['remaining']
    util = (ts / tb * 100) if tb else 0
    kpi = Table([["Total Budget", "MN Issued (Utilized)", "MN Approved", "Remaining Budget", "Utilization"],
                 [f"{tb:,.0f}", f"{ts:,.0f}", f"{ta:,.0f}", f"{rem:,.0f}", f"{util:.1f}%"]], colWidths=[154] * 5)
    kpi.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#1F4E79')), ('TEXTCOLOR', (0, 0), (-1, 0), colors.white),
        ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'), ('FONTSIZE', (0, 0), (-1, 0), 8),
        ('FONTNAME', (0, 1), (-1, 1), 'Helvetica-Bold'), ('FONTSIZE', (0, 1), (-1, 1), 13),
        ('ALIGN', (0, 0), (-1, -1), 'CENTER'), ('GRID', (0, 0), (-1, -1), 0.4, colors.grey),
        ('TOPPADDING', (0, 1), (-1, 1), 7), ('BOTTOMPADDING', (0, 1), (-1, 1), 7)]))
    story += [kpi, Spacer(1, 4), Paragraph("All amounts in BDT.", cell), Spacer(1, 6)]

    palette = [colors.HexColor(c) for c in ('#1F4E79', '#E67E22', '#27AE60', '#8E44AD')]
    ov = _bar_chart(["Total Budget", "MN Issued", "MN Approved", "Remaining"], [[tb, ts, ta, rem]], ["Amount"],
                    palette, 380, 235, "Budget vs. Expenditure Overview (BDT)")
    if status_counts is not None and len(status_counts):
        pie = _pie_chart(list(status_counts['Status']), [float(x) for x in status_counts['Count']], 380, 235,
                         f"MN Status Distribution - FY {fy}")
        story.append(Table([[ov, pie]], colWidths=[385, 385]))
    else:
        story.append(ov)

    # department chart + breakdown
    dep = df_status.groupby('department', as_index=False)[['total_budget', 'Total Utilized Cost', 'MN_approved', 'Remaining Balance']].sum()
    story.append(PageBreak())
    short = [(x if len(x) <= 16 else x[:15] + '.') for x in dep['department'].astype(str)]
    story.append(_bar_chart(short, [list(dep['total_budget']), list(dep['Total Utilized Cost']), list(dep['MN_approved'])],
                            ["Budget", "MN Issued", "MN Approved"], palette[:3], 770, 270,
                            "Department-wise Budget vs. MN Issued vs. MN Approved (BDT)"))
    story.append(Paragraph("Detailed Departmental Breakdown", h2))
    rows = [["Department", "Cost Area", "Total Budget", "MN Issued", "MN Approved", "Remaining"]]
    sub_rows = []
    for dname, g in df_status.sort_values(['department', 'cost_area']).groupby('department'):
        for _, r in g.iterrows():
            rows.append([Paragraph(escape(str(dname)), cell), Paragraph(escape(str(r['cost_area'])), cell),
                         f"{r['total_budget']:,.0f}", f"{r['Total Utilized Cost']:,.0f}", f"{r['MN_approved']:,.0f}", f"{r['Remaining Balance']:,.0f}"])
        rows.append(["", "SUBTOTAL", f"{g['total_budget'].sum():,.0f}", f"{g['Total Utilized Cost'].sum():,.0f}",
                     f"{g['MN_approved'].sum():,.0f}", f"{g['Remaining Balance'].sum():,.0f}"])
        sub_rows.append(len(rows) - 1)
    rows.append(["GRAND TOTAL", "", f"{tb:,.0f}", f"{ts:,.0f}", f"{ta:,.0f}", f"{rem:,.0f}"])
    bt = _pdf_table(rows, [150, 190, 105, 105, 105, 105], right_cols=(2, 3, 4, 5), total_row=True)
    ex = [('FONTNAME', (0, r), (-1, r), 'Helvetica-Bold') for r in sub_rows] + \
         [('BACKGROUND', (0, r), (-1, r), colors.HexColor('#EAF0F7')) for r in sub_rows]
    from reportlab.platypus import TableStyle as _TS
    bt.setStyle(_TS(ex))
    story.append(bt)

    def mn_table(title, df, empty_msg):
        story.append(PageBreak())
        story.append(Paragraph(title, h2))
        if df is None or df.empty:
            story.append(Paragraph(empty_msg, cell))
            return
        data = [["SL", "MN No", "Issue Date", "Department", "Cost Area", "Particulars", "Supplier", "Status", "Amount (BDT)"]]
        total = 0.0
        for i, r in enumerate(df.itertuples(index=False), 1):
            amt = float(r.landed_total_cost or 0)
            total += amt
            part = _txt(r.mn_particulars)
            data.append([str(i), Paragraph(escape(_txt(r.mn_number)), cell), _txt(r.mn_issue_date),
                         Paragraph(escape(_txt(r.department)), cell), Paragraph(escape(_txt(r.cost_area)), cell),
                         Paragraph(escape(part[:140] + ("..." if len(part) > 140 else "")), cell),
                         Paragraph(escape(_txt(r.supplier_vendor)), cell), Paragraph(escape(_txt(r.status)), cell), f"{amt:,.2f}"])
        data.append(["", "", "", "", "", "", "", f"TOTAL ({len(df)})", f"{total:,.2f}"])
        story.append(_pdf_table(data, [24, 72, 56, 82, 82, 190, 92, 80, 92], right_cols=(8,), total_row=True))

    mn_table(f"Approved MNs (Finance Approved / PO Issued / Completed) - {len(approved_df)}", approved_df, "No approved MNs for this year.")
    mn_table(f"MNs Pending Approval (Pending / Approved by SRPM / Approved by AD) - {len(pending_df)}", pending_df, "No MNs are pending approval.")

    # indent financial summary
    ind = [Paragraph(f"Indent Financial Summary - FY {fy}", h2)]
    idata = [["Status", "Indents", "Items", "Estimated Amount (BDT)"]]
    for _, r in indent_summary.iterrows():
        idata.append([r['Status'], str(int(r['Indents'])), str(int(r['Items'])), f"{r['Amount (BDT)']:,.2f}"])
    ind.append(_pdf_table(idata, [160, 80, 80, 150], right_cols=(1, 2, 3)))
    ind.append(Spacer(1, 6))
    ind.append(Paragraph(f"Indent budget: {indent_fund['budget']:,.0f} BDT | Purchased (cash {indent_fund['cash']:,.0f}, cheque "
                         f"{indent_fund['cheque']:,.0f}): {indent_fund['spent']:,.0f} BDT | Remaining: {indent_fund['remaining']:,.0f} BDT", cell))
    story.append(Spacer(1, 14))
    story.append(KeepTogether(ind))
    doc.build(story, onFirstPage=_pdf_footer, onLaterPages=_pdf_footer)
    return buf.getvalue()


@st.cache_data(ttl=86400, show_spinner=False)
def _fetch_logo(url):
    import urllib.request
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=8) as resp:
        data = resp.read()
    if not data:
        raise ValueError("empty logo")
    return data

def get_logo_bytes():
    """The software logo as bytes for PDFs; None if it cannot be fetched (PDF then uses text only)."""
    try:
        return _fetch_logo(main_logo)
    except Exception:
        return get_template_logo_bytes()   # embedded copy of the company logo

def _pdf_download_button(label, data, file_name, on_click=None, args=None):
    """Download button that keeps the popup open where Streamlit supports on_click='ignore'.
    With on_click, the callback runs when the file is downloaded (the popup then closes)."""
    if on_click is not None:
        st.download_button(label, data=data, file_name=file_name, mime="application/pdf",
                           type="primary", on_click=on_click, args=args)
        return
    try:
        st.download_button(label, data=data, file_name=file_name, mime="application/pdf",
                           type="primary", on_click="ignore")
    except TypeError:
        st.download_button(label, data=data, file_name=file_name, mime="application/pdf", type="primary")

# --- POPUPS ---
@st.dialog("Finished Indents Report", width="large")
def finished_indents_dialog(d_from, d_to):
    bills = load_data("""
        SELECT r.bill_no, r.bill_date, r.indent_no, r.supplier, r.payment_mode,
               r.total_bill_amount, r.fiscal_year, STRING_AGG(d.description, '; ') AS items
        FROM indent_purchase_record r
        LEFT JOIN indent_goods_details d ON r.bill_no = d.bill_no
        WHERE r.bill_date >= :s AND r.bill_date <= :e
        GROUP BY r.bill_no, r.bill_date, r.indent_no, r.supplier, r.payment_mode, r.total_bill_amount, r.fiscal_year
        ORDER BY r.bill_date, r.bill_no
    """, {"s": str(d_from), "e": str(d_to)})
    st.caption(f"Period: {d_from:%d %b %Y} to {d_to:%d %b %Y}")
    if bills.empty:
        st.info("No indent bills were recorded in this period.")
        return
    bills['total_bill_amount'] = pd.to_numeric(bills['total_bill_amount'], errors='coerce').fillna(0)
    total = bills['total_bill_amount'].sum()
    c1, c2 = st.columns(2)
    c1.metric("Finished Indent Bills", len(bills))
    c2.metric("Total Indent Purchase", f"{total:,.2f} BDT")
    by_mode = bills.groupby('payment_mode', as_index=False).agg(Bills=('bill_no', 'count'), Amount=('total_bill_amount', 'sum'))
    st.dataframe(by_mode.style.format({'Amount': '{:,.2f}'}), hide_index=True, width='stretch')
    st.dataframe(
        bills.rename(columns={'bill_no': 'Bill No', 'bill_date': 'Bill Date', 'indent_no': 'Indent No(s)',
                              'supplier': 'Supplier', 'payment_mode': 'Payment', 'total_bill_amount': 'Amount (BDT)',
                              'fiscal_year': 'Year', 'items': 'Items Purchased'}),
        hide_index=True, width='stretch')
    try:
        pdf = build_indent_report_pdf(bills, d_from, d_to, st.session_state.get('username', ''), get_logo_bytes())
        _pdf_download_button("📥 Save as PDF", pdf, f"finished_indents_{d_from}_{d_to}.pdf")
    except ImportError:
        st.error("PDF export needs the 'reportlab' package. Add 'reportlab' to requirements.txt.")

@st.dialog("Indent Approval Sheet", width="large")
def indent_approval_dialog(items_df, fy):
    base = items_df.copy().reset_index(drop=True)
    base['quantity'] = pd.to_numeric(base['quantity'], errors='coerce').fillna(0)
    base['rate'] = pd.to_numeric(base['rate'], errors='coerce').fillna(0)
    sig = hashlib.md5("_".join(map(str, base['indent_id'])).encode()).hexdigest()[:10]
    # quantities already written back to the registry from this popup
    _saved = st.session_state.get(f"approval_saved_{sig}", {})
    for _i, _r in base.iterrows():
        if int(_r['indent_id']) in _saved:
            base.loc[_i, 'quantity'] = _saved[int(_r['indent_id'])]

    summary = st.container()   # filled in after the editor so it reflects the edits
    st.caption("Untick **Include** to take an item out of this approval sheet, or change **Approved Qty** "
               "to adjust the quantity to be purchased. Quantity changes are written back to the indent registry.")
    editor_src = pd.DataFrame({
        "Include": True,
        "Indent No": base['indent_number'].astype(str),
        "Year": base['fiscal_year'],
        "Description": base['item_description'],
        "Needed At": base['needed_at'].fillna(""),
        "Unit": base['unit'],
        "Rate": base['rate'],
        "Requested Qty": base['quantity'],
        "Approved Qty": base['quantity'],
    })
    edited = st.data_editor(
        editor_src, hide_index=True, width='stretch', key=f"approval_editor_{sig}",
        disabled=["Indent No", "Year", "Description", "Needed At", "Unit", "Rate", "Requested Qty"],
        column_config={
            "Include": st.column_config.CheckboxColumn("Include", help="Untick to remove this item from the sheet"),
            "Rate": st.column_config.NumberColumn("Rate", format="%.2f"),
            "Requested Qty": st.column_config.NumberColumn("Requested Qty", format="%g"),
            "Approved Qty": st.column_config.NumberColumn("Approved Qty", min_value=0.0, step=1.0, format="%g",
                                                          help="Quantity to be purchased"),
        })

    qty = pd.to_numeric(edited["Approved Qty"], errors='coerce').fillna(0)
    keep = edited["Include"] & (qty > 0)
    sel = base[keep].copy()
    sel['quantity'] = qty[keep]
    sel['amount'] = sel['quantity'] * sel['rate']
    total = sel['amount'].sum()
    removed = int((~edited["Include"]).sum())
    zero_qty = int((edited["Include"] & (qty <= 0)).sum())

    with summary:
        if sel.empty:
            st.warning("No items are selected for this approval sheet.")
        else:
            c1, c2, c3 = st.columns(3)
            c1.metric("Indents", sel['indent_number'].nunique())
            c2.metric("Items", len(sel))
            c3.metric("Estimated Value", f"{total:,.2f} BDT")
            fund = get_indent_fund(fy)
            if fund['has_head']:
                after = fund['remaining'] - total
                st.info(f"Indent fund {fy}: available {fund['remaining']:,.2f} BDT, "
                        f"balance after this sheet {after:,.2f} BDT.")
                if after < 0:
                    st.warning("The estimated value exceeds the available indent fund.")
            else:
                st.warning(f"No '{INDENT_AREA}' budget head under {INDENT_DEPT} exists for {fy}.")
    notes = []
    if removed:
        notes.append(f"{removed} item(s) removed from this sheet")
    if zero_qty:
        notes.append(f"{zero_qty} item(s) with zero quantity left out")
    if notes:
        st.caption(" · ".join(notes) + ". Items without a rate show an estimated amount of 0.")
    else:
        st.caption("Items without a rate show an estimated amount of 0.")
    if sel.empty:
        return
    # quantity edits that differ from the registry
    changes = []
    for _i in sel.index:
        if abs(float(qty[_i]) - float(base.loc[_i, 'quantity'])) > 1e-9:
            changes.append((int(base.loc[_i, 'indent_id']), float(qty[_i]), float(base.loc[_i, 'rate'])))
    if changes:
        st.info(f"✏️ {len(changes)} quantity change(s) differ from the registry. They are saved to the registry "
                f"when you export the PDF, or you can save them now.")
        if st.button("💾 Save quantity changes to registry", key=f"save_qty_{sig}"):
            save_indent_qty_changes(changes)
            _saved = dict(st.session_state.get(f"approval_saved_{sig}", {}))
            _saved.update({c[0]: c[1] for c in changes})
            st.session_state[f"approval_saved_{sig}"] = _saved
            st.toast(f"Saved {len(changes)} quantity change(s) to the indent registry.")
            try:
                st.rerun(scope="fragment")
            except TypeError:
                st.rerun()

    def _save_on_export(chg):
        save_indent_qty_changes(chg)
        _sv = dict(st.session_state.get(f"approval_saved_{sig}", {}))
        _sv.update({c[0]: c[1] for c in chg})
        st.session_state[f"approval_saved_{sig}"] = _sv
        st.toast(f"Saved {len(chg)} quantity change(s) to the indent registry.")

    try:
        fund = get_indent_fund(fy)
        pdf = build_approval_sheet_pdf(sel, fy, fund, st.session_state.get('username', ''), get_logo_bytes())
        if changes:
            _pdf_download_button("📥 Save as PDF (and save quantity changes)", pdf, f"indent_approval_sheet_{fy}.pdf",
                                 on_click=_save_on_export, args=(changes,))
        else:
            _pdf_download_button("📥 Save as PDF", pdf, f"indent_approval_sheet_{fy}.pdf")
    except ImportError:
        st.error("PDF export needs the 'reportlab' package. Add 'reportlab' to requirements.txt.")

# --- CORE FUNCTION: Budget vs. Cost Status Calculation ---
@st.cache_data
def calculate_status(fy: int):
    """Budget vs. utilization for ONE fiscal year. Requests count against the year they were issued."""
    budgets = load_data("SELECT * FROM budget_heads WHERE fiscal_year = :fy", {"fy": fy})
    requests = load_data("SELECT * FROM requests WHERE fiscal_year = :fy", {"fy": fy})

    if budgets.empty:
        return pd.DataFrame(), 0, 0, 0 

    budgets['total_budget'] = pd.to_numeric(budgets['total_budget'], errors='coerce').fillna(0)
    
    if not requests.empty:
        requests['landed_total_cost'] = pd.to_numeric(requests['landed_total_cost'], errors='coerce').fillna(0)
        
        # 1. Calculate Total Utilized (MN_issued) - All except Rejected
        spent_by_area = requests[requests['status'] != 'Rejected'].groupby('cost_area')['landed_total_cost'].sum().reset_index()
        
        # 2. NEW: Calculate MN_approved (Criteria: Finance Approved, PO Issued, Completed)
        approved_statuses = ["Finance Approved", "PO Issued", "Completed"]
        approved_by_area = requests[requests['status'].isin(approved_statuses)].groupby('cost_area')['landed_total_cost'].sum().reset_index()
        approved_by_area.rename(columns={'landed_total_cost': 'MN_approved'}, inplace=True)
        
        # Merge data
        merged = pd.merge(budgets, spent_by_area, on='cost_area', how='left').fillna(0)
        merged = pd.merge(merged, approved_by_area, on='cost_area', how='left').fillna(0)
    else:
        merged = budgets.copy()
        merged['landed_total_cost'] = 0
        merged['MN_approved'] = 0
            
    merged.rename(columns={'landed_total_cost': 'Total Utilized Cost'}, inplace=True)

    # The Indent budget head is consumed by indent bills (not MNs)
    ind_mask = is_indent_head(merged)
    if ind_mask.any():
        ind_df = load_data("SELECT COALESCE(SUM(total_bill_amount), 0) AS s FROM indent_purchase_record WHERE fiscal_year = :fy", {"fy": fy})
        ind_spent = float(pd.to_numeric(ind_df.iloc[0]['s'], errors='coerce') or 0)
        first = merged[ind_mask].index[0]
        merged.loc[first, 'Total Utilized Cost'] += ind_spent
        merged.loc[first, 'MN_approved'] += ind_spent
    merged['Remaining Balance'] = merged['total_budget'] - merged['Total Utilized Cost']
    
    total_budget = merged['total_budget'].sum()
    total_spent = merged['Total Utilized Cost'].sum()
    remaining = total_budget - total_spent

    merged['Utilization %'] = merged.apply(
        lambda row: (row['Total Utilized Cost'] / row['total_budget']) * 100 
                    if row['total_budget'] > 0 else 0, 
        axis=1
    )
    
    return merged, total_budget, total_spent, remaining

@st.fragment
def message_board():
    st.title("📋 Community Message Board")
    try:
        _mx = latest_msg_id()
        st.session_state['chat_last_id'] = _mx
        st.session_state['chat_pending'] = []
        set_seen_msg_id(st.session_state['username'], _mx)
    except Exception:
        pass
    
    # Message Input Section
    with st.form("message_form", clear_on_submit=True):
        user_msg = st.text_area("Post a message for all users:", placeholder="Type your update here...")
        submit = st.form_submit_button("Post Message")
        
        if submit and user_msg.strip():
            # 1. Define the query using named placeholders (:key)
            query = "INSERT INTO messages (username, message) VALUES (:user, :msg)"
            
            # 2. Define the parameters in a dictionary
            params = {
                "user": st.session_state['username'],
                "msg": user_msg
            }
            
            # 3. Use the centralized execution function
            execute_query(query, params)
            
            st.success("Message posted!")

    st.markdown("---")
    # Display Messages Section
    with st.spinner("Fetching latest messages..."):
        messages_df = load_data("SELECT username, message, timestamp FROM messages ORDER BY timestamp DESC LIMIT 50")
    
    if not messages_df.empty:
        for index, row in messages_df.iterrows():
            with st.container(border=True):
                col1, col2 = st.columns([1, 4])
                with col1:
                    st.markdown(f"**{row['username']}**")
                    st.caption(f"{row['timestamp']}")
                with col2:
                    st.write(row['message'])
    else:
        st.info("No messages yet. Be the first to post!")

# --- APP LAYOUT ---
st.set_page_config(page_title="TBL R&M Tracker", layout="wide")
# Only run init_db once per session to save latency
if 'db_initialized' not in st.session_state:
    with st.spinner("Initializing database connection..."):
        init_db()
        st.session_state['db_initialized'] = True

if 'logged_in' not in st.session_state:
    st.session_state['logged_in'] = False
if 'current_goods_data' not in st.session_state:
    st.session_state['current_goods_data'] = []
if 'role' not in st.session_state:
    st.session_state['role'] = None
if 'username' not in st.session_state:
    st.session_state['username'] = None
if 'mn_submission_result' not in st.session_state:
    st.session_state['mn_submission_result'] = None
if 'mn_submission_status' not in st.session_state:
    st.session_state['mn_submission_status'] = None
if 'show_mn_details' not in st.session_state:
    st.session_state['show_mn_details'] = False
if 'show_admin_edit' not in st.session_state:
    st.session_state['show_admin_edit'] = False
if 'edit_mn_id' not in st.session_state:
    st.session_state['edit_mn_id'] = None


# --- LOGIN PAGE ---
def login_page():
    st.sidebar.subheader("Login")
    username = st.sidebar.text_input("Username")
    password = st.sidebar.text_input("Password", type='password')
    
    if st.sidebar.button("Login"):
        # 1. Define query with a named parameter (:user)
        query = "SELECT password_hash, role FROM users WHERE username = :user"
        
        # 2. Define parameters in a dictionary
        params = {"user": username}

        # 3. Use the centralized load_data function 
        # (This returns a Pandas DataFrame instead of a tuple)
        user_df = load_data(query, params=params)

        if not user_df.empty:
            # 4. Extract data from the first row of the DataFrame
            stored_hash = user_df.iloc[0]['password_hash']
            role = user_df.iloc[0]['role']
            
            if check_hashes(password, stored_hash):
                st.session_state['logged_in'] = True
                st.session_state['role'] = role
                st.session_state['username'] = username
                st.session_state['login_msgs_checked'] = False
                st.session_state['chat_last_id'] = None
                st.session_state['chat_pending'] = []
                st.success(f"Logged in as {role}!")
                calculate_status.clear()
                st.rerun() 
            else:
                st.sidebar.error("Incorrect Password")
        else:
            st.sidebar.error("User not found")

    st.sidebar.markdown("---")
    
    st.sidebar.subheader("Registered Users")
    users_df = load_data("SELECT username, role FROM users ORDER BY username")
    if not users_df.empty:
        users_df['Status'] = users_df['username'].apply(
            lambda x: 'Active' if x == st.session_state.get('username') and st.session_state['logged_in'] else 'Inactive'
        )
        users_df.rename(columns={'username': 'Username', 'role': 'Role'}, inplace=True)
        st.sidebar.dataframe(users_df[['Username', 'Role', 'Status']], width='stretch', hide_index=True)
    else:
        st.sidebar.info("No users registered.")
    
# --- LOGOUT FUNCTION ---
def logout():
    st.session_state['login_msgs_checked'] = False
    st.session_state['chat_last_id'] = None
    st.session_state['chat_pending'] = []
    st.session_state['logged_in'] = False
    st.session_state['role'] = None
    st.session_state['username'] = None
    st.session_state['mn_submission_result'] = None
    st.session_state['mn_submission_status'] = None
    st.session_state['show_mn_details'] = False
    st.session_state['show_admin_edit'] = False
    st.session_state['edit_mn_id'] = None
    st.rerun()

# --- MAIN APPLICATION LOGIC ---
if not st.session_state['logged_in']:
    st.markdown(f'<img src="{STATIC_LOGO_URI}" class="pepsi-logo">', unsafe_allow_html=True)
    login_page()
    st.title("TBL R&M Tracker - Please Log In")
    st.caption(f"Version {APP_VERSION}")
else:
# --- MAIN APPLICATION LOGIC ---
    # ... (login check) ...
    st.sidebar.markdown(f"**Logged in as:** **{st.session_state['username']}** ({st.session_state['role'].title()})")
    st.sidebar.caption(f"Version {APP_VERSION}")
    if st.sidebar.button("Logout"):
        logout()
        
    # --- NEW DYNAMIC MENU LOGIC ---
    role = st.session_state['role']
    
    # Define available pages for each role
    # User: Requests (View), Balance Sheet, Tracker, Indent
    if role == 'user':
        menu = ["🏠 Home", "🔎 View & Filter Requests", "📝 New Request (MN)", "🖨️ MN Template & Print", "📊 Budget Balance Sheet", "📋 Message Board", "💰 LC/PO & Payment Tracker", "🛒 Indent & Purchase Record"]
    
    # Super: All accept "Users & Access Control" & "Budget Setup & Import"
    elif role == 'super':
        menu = [
            "🏠 Home", "🔎 View & Filter Requests", 
            "📝 New Request (MN)", "🖨️ MN Template & Print", 
            "📊 Budget Balance Sheet", 
            "📋 Message Board",
            "💰 LC/PO & Payment Tracker", 
            "🛒 Indent & Purchase Record", 
            "📜 Event Log",
        ]
        
    # Administrator: All pages
    else: # administrator
        menu = [
            "🏠 Home", "🔎 View & Filter Requests", 
            "📝 New Request (MN)", "🖨️ MN Template & Print", 
            "📊 Budget Balance Sheet", 
            "📋 Message Board",
            "💰 LC/PO & Payment Tracker", 
            "🛒 Indent & Purchase Record", 
            "⚙️ Budget Setup & Import",
            "👥 Users & Access Control",
            "📜 Event Log",
            "📂 View Documents"
        ]
        
    st.sidebar.markdown("---")
    years = get_available_years()
    fy = st.sidebar.selectbox("📅 Fiscal Year", years, index=years.index(CURRENT_YEAR), key="selected_fy")
    st.sidebar.markdown("---")
    _nav_to = st.session_state.pop('nav_request', None)   # set by the Home page tiles
    if _nav_to:
        for _m in menu:
            if _m.split(' ', 1)[-1].strip() == _nav_to:
                st.session_state['nav_page'] = _m
    if st.session_state.get('nav_page') not in menu:
        st.session_state['nav_page'] = menu[0]            # Home is the landing page
    page = st.sidebar.radio("Go to", menu, key="nav_page")
    st.sidebar.markdown("---")
    page_name = page.split(' ', 1)[-1].strip()

    # --- messages: one-time summary at login, then live chat popup ---
    if not st.session_state.get('login_msgs_checked'):
        st.session_state['login_msgs_checked'] = True
        try:
            check_login_messages(st.session_state['username'])
        except Exception as _e:
            print("login message check skipped:", _e)
    chat_popup(page_name)

    if page_name == "Home":
        st.session_state['mn_submission_result'] = None
        st.session_state['mn_submission_status'] = None
        st.session_state['show_mn_details'] = False
        st.session_state['show_admin_edit'] = False
        st.session_state['edit_mn_id'] = None

        # --- compact styling for the header figures and the action cards ---
        _svg = {   # simple line icons (24x24)
            "new_mn": '<path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><polyline points="14 2 14 8 20 8"/><line x1="12" y1="18" x2="12" y2="12"/><line x1="9" y1="15" x2="15" y2="15"/>',
            "mn_print": '<polyline points="6 9 6 2 18 2 18 9"/><path d="M6 18H4a2 2 0 0 1-2-2v-5a2 2 0 0 1 2-2h16a2 2 0 0 1 2 2v5a2 2 0 0 1-2 2h-2"/><rect x="6" y="14" width="12" height="8"/>',
            "new_indent": '<path d="M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2"/><rect x="8" y="2" width="8" height="4" rx="1"/><line x1="12" y1="11" x2="12" y2="17"/><line x1="9" y1="14" x2="15" y2="14"/>',
            "new_bill": '<rect x="2" y="5" width="20" height="14" rx="2"/><line x1="2" y1="10" x2="22" y2="10"/><line x1="6" y1="15" x2="10" y2="15"/>',
            "mn_status": '<polyline points="23 4 23 10 17 10"/><polyline points="1 20 1 14 7 14"/><path d="M3.51 9a9 9 0 0 1 14.85-3.36L23 10M1 14l4.64 4.36A9 9 0 0 0 20.49 15"/>',
            "mn_edit": '<path d="M12 20h9"/><path d="M16.5 3.5a2.121 2.121 0 0 1 3 3L7 19l-4 1 1-4L16.5 3.5z"/>',
            "appr_sheet": '<polyline points="9 11 12 14 22 4"/><path d="M21 12v7a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11"/>',
            "bill_summary": '<line x1="18" y1="20" x2="18" y2="10"/><line x1="12" y1="20" x2="12" y2="4"/><line x1="6" y1="20" x2="6" y2="14"/>',
            "bs_print": '<path d="M21.21 15.89A10 10 0 1 1 8 2.83"/><path d="M22 12A10 10 0 0 0 12 2v10z"/>',
        }
        _style = {   # accent colour and group label per tile
            "new_mn": ("#2563EB", "MN"), "mn_print": ("#0D9488", "MN"), "mn_status": ("#7C3AED", "MN"),
            "mn_edit": ("#E11D48", "MN"), "new_indent": ("#EA580C", "Indent"), "new_bill": ("#D97706", "Indent"),
            "appr_sheet": ("#16A34A", "Indent"), "bill_summary": ("#0891B2", "Report"), "bs_print": ("#4F46E5", "Report"),
        }
        _rgb = lambda h, a: f"rgba({int(h[1:3], 16)},{int(h[3:5], 16)},{int(h[5:7], 16)},{a})"
        _css = """
            .st-key-home_head h1 { font-size: 1.7rem; padding: 0.2rem 0 0.1rem 0; }
            .st-key-home_kpis [data-testid="stMetricValue"] { font-size: 1.2rem; }
            .st-key-home_kpis [data-testid="stMetricLabel"] p { font-size: 0.78rem; }
            [class*="st-key-tilebox_"] { border-radius: 14px; padding: 16px 16px 12px 16px; min-height: 238px;
                border: 1px solid rgba(128,128,128,0.25); transition: box-shadow .15s ease, transform .15s ease; }
            [class*="st-key-tilebox_"]:hover { box-shadow: 0 8px 20px rgba(0,0,0,0.18); transform: translateY(-2px); }
            [class*="st-key-tilebox_"] .stButton, [class*="st-key-tilebox_"] .stButton > button { width: 100%; }
            [class*="st-key-tilebox_"] .stButton > button { color: #fff; border: none; font-weight: 600; }
            [class*="st-key-tilebox_"] .stButton > button:hover { color: #fff; filter: brightness(1.12); }
            [class*="st-key-tilebox_"] .stButton > button:disabled { background: #8a8f98 !important; color: #fff; opacity: .65; }
            .tile-top { display: flex; align-items: center; justify-content: space-between; margin-bottom: 10px; }
            .tile-icon { width: 46px; height: 46px; border-radius: 12px; display: flex; align-items: center;
                justify-content: center; box-shadow: 0 3px 8px rgba(0,0,0,0.25); }
            .tile-icon svg { width: 26px; height: 26px; stroke: #fff; fill: none; stroke-width: 2;
                stroke-linecap: round; stroke-linejoin: round; }
            .tile-chip { font-size: .66rem; font-weight: 700; letter-spacing: .07em; text-transform: uppercase;
                border: 1px solid; border-radius: 999px; padding: 2px 9px; }
            .tile-title { font-size: 1.0rem; font-weight: 700; line-height: 1.25; height: 2.5em; overflow: hidden; }
            .tile-desc { font-size: .8rem; opacity: .75; line-height: 1.35; height: 4.1em; overflow: hidden; margin-bottom: 6px; }
        """
        for _k, (_c, _cat) in _style.items():
            _css += (f' .st-key-tilebox_{_k} {{ background: linear-gradient(135deg, {_rgb(_c, 0.16)} 0%, {_rgb(_c, 0.04)} 100%);'
                     f' border-top: 5px solid {_c}; }}'
                     f' .st-key-tilebox_{_k} .stButton > button:not(:disabled) {{ background: {_c}; }}')
        st.markdown(f"<style>{_css}</style>", unsafe_allow_html=True)

        with st.container(key="home_head"):
            st.title(f"🏠 Welcome, {st.session_state['username']}")
        st.caption(f"Signed in as {role.title()} · Fiscal year {fy}. Choose a job below to jump straight to it.")

        _ds, _tb, _ts, _rem = calculate_status(fy)
        _rq = load_data("SELECT status FROM requests WHERE fiscal_year = :fy", {"fy": fy})
        _n_pend = int(_rq['status'].isin(PENDING_MN_STATUSES).sum()) if not _rq.empty else 0
        _isum = get_indent_summary(fy)
        _ifund = get_indent_fund(fy)
        with st.container(key="home_kpis"):
            k1, k2, k3, k4 = st.columns(4)
            k1.metric(":material/pending_actions: MNs Pending Approval", _n_pend)
            k2.metric(":material/account_balance_wallet: Budget Remaining", f"{_rem:,.0f} BDT")
            k3.metric(":material/inventory_2: Indents Not Purchased", int(_isum.loc[2, 'Indents']))
            k4.metric(":material/savings: Indent Fund Remaining", f"{_ifund['remaining']:,.0f} BDT")
        st.markdown("---")
        st.subheader("What would you like to do?")

        for _r0 in range(0, len(HOME_TILES), 3):
            for _col, _tile in zip(st.columns(3), HOME_TILES[_r0:_r0 + 3]):
                with _col:
                    _ok = _tile.get('roles') is None or role in _tile['roles']
                    _c, _cat = _style[_tile['key']]
                    with st.container(key=f"tilebox_{_tile['key']}"):
                        st.markdown(
                            f'<div class="tile-top"><div class="tile-icon" style="background:{_c}">'
                            f'<svg viewBox="0 0 24 24">{_svg[_tile["key"]]}</svg></div>'
                            f'<span class="tile-chip" style="color:{_c};border-color:{_rgb(_c, 0.45)}">{_cat}</span></div>'
                            f'<div class="tile-title">{_tile["title"]}</div>'
                            f'<div class="tile-desc">{_tile["desc"]}</div>', unsafe_allow_html=True)
                        st.button("Open →" if _ok else "🔒 Administrator only", key=f"tile_{_tile['key']}",
                                  disabled=not _ok, on_click=_go_tile, args=(_tile,))

    elif page_name == "View & Filter Requests":
        st.session_state['mn_submission_result'] = None
        st.session_state['mn_submission_status'] = None
        st.session_state['show_mn_details'] = False
        
        st.title("🔍 Existing Entries & Tracking Status")
        
        # All years (distinct) for the edit dropdowns; the budget check validates the year on save
        budgets = load_data("SELECT DISTINCT cost_area, department FROM budget_heads")
        budgets = budgets[~is_indent_head(budgets)]  # the Indent head is only used by indent bills
        config_data = load_data("SELECT key, value FROM exchange_config")
        config_dict = config_data.set_index('key')['value'].to_dict()
        
        fx_rates = {
            "BDT": 1.0, 
            "USD": config_dict.get('USD_rate', 110.00), 
            "EUR": config_dict.get('EUR_rate', 120.00),
            "GBP": config_dict.get('GBP_rate', 130.00),
            "INR": config_dict.get('INR_rate', 1.50),
            "Other": config_dict.get('OTHER_rate', 100.00)
        }
        customs_duty_pct = config_dict.get('CustomsDuty_pct', 0.05)
        
        with st.spinner("Calculating budget status and loading data..."):
            df_status, total_budget, total_spent, remaining = calculate_status(fy)
        if not df_status.empty:
            st.markdown("""<style>
                .st-key-req_kpis [data-testid="stMetricValue"] { font-size: 1.25rem; }
                .st-key-req_kpis [data-testid="stMetricLabel"] p { font-size: 0.8rem; }
                </style>""", unsafe_allow_html=True)
            with st.container(key="req_kpis"):
                col1, col2, col3 = st.columns(3)
                col1.metric(f"Total Budget {fy} (BDT)", f"{total_budget:,.0f}")
                col2.metric("Total Utilized Cost", f"{total_spent:,.0f}")
                col3.metric("Remaining Balance", f"{remaining:,.0f}")
            st.markdown("---")

        show_all_years = st.checkbox("Show requests from all years", value=False, key="show_all_years")
        if show_all_years:
            requests_df = load_data("SELECT * FROM requests")
        else:
            requests_df = load_data("SELECT * FROM requests WHERE fiscal_year = :fy", {"fy": fy})
        
        if requests_df.empty:
            st.info(f"No requests found for {fy}.")
        else:
            st.subheader("🛠️ Admin Tools (Edit & Status Update)")
            action_df = requests_df.sort_values(by='date_logged', ascending=False)
            action_options = ['--- Select a Request ID to Action ---'] + [
                f"ID {row['id']} - MN: {row['mn_number']} ({row['status']})" 
                for index, row in action_df.iterrows()
            ]

            col_a1, col_a2 = st.columns(2)
            selected_action_display = col_a1.selectbox("Select Request for Action", options=action_options, key="admin_action_select")
            
            selected_id = None
            if selected_action_display != '--- Select a Request ID to Action ---':
                try:
                    selected_id = int(selected_action_display.split(' - ')[0].replace('ID ', ''))
                except Exception:
                    pass
            
            if st.session_state['role'] == 'administrator':
                workflow_statuses = ["Pending", "Approved by SRPM", "Approved by AD", "Finance Approved", "Rejected", "PO Issued", "Completed"]
                
                with col_a2.form("status_update_form", clear_on_submit=True):
                    current_status = action_df[action_df['id'] == selected_id]['status'].iloc[0] if selected_id else "Pending"
                    new_status = st.selectbox("New Status", workflow_statuses, 
                                              index=workflow_statuses.index(current_status) if current_status in workflow_statuses else 0,
                                              key="new_status_select")
                        
                    if st.form_submit_button("Apply Status Change"):
                        if selected_id:
                            with st.spinner("Updating status in database..."):
                                # 2. Pass the parameters as a dictionary
                                query = "UPDATE requests SET status = :status WHERE id = :id"
                                params = {"status": new_status, "id": selected_id}
                                
                                execute_query(query, params)
                                
                                log_event("MN_STATUS_CHANGE", f"MN ID {selected_id} status changed from {current_status} to {new_status}.")
                                calculate_status.clear()
                                st.success(f"Status for Request ID {selected_id} updated to **{new_status}**.")
                                st.rerun()
                        else:
                            st.warning("Please select a request.")
                            
                if selected_id and col_a1.button(f"✏️ Edit ID {selected_id} Details", type="secondary"):
                    st.session_state['show_admin_edit'] = True
                    st.session_state['edit_mn_id'] = selected_id
                    st.rerun()
            
            st.markdown("---")

            if st.session_state['show_admin_edit'] and st.session_state['edit_mn_id']:
                edit_id = st.session_state['edit_mn_id']
                
                # 1. Update SQL to use :id (PostgreSQL/SQLAlchemy style)
                query = "SELECT * FROM requests WHERE id = :id"
                
                # 2. Pass the parameter as a dictionary
                params = {"id": edit_id}
                
                # 3. Use the load_data function with named params
                record_to_edit_df = load_data(query, params=params)
                
                if record_to_edit_df.empty:
                    st.error(f"Could not find request with ID {edit_id}.")
                    st.session_state['show_admin_edit'] = False
                    st.session_state['edit_mn_id'] = None
                    st.stop()
                
                original_data = record_to_edit_df.iloc[0].to_dict()
                original_landed_cost = original_data['landed_total_cost']
                original_cost_area = original_data['cost_area']
                st.header(f"✏️ Editing Request ID: {edit_id} (MN: {original_data['mn_number']})")
                departments = sorted(budgets['department'].unique().tolist())
                
                with st.form("admin_edit_form"):
                    st.subheader("1. General & Categorization")
                    col1, col2, col3 = st.columns(3)
                    issue_date_val = datetime.strptime(original_data['mn_issue_date'], "%Y-%m-%d").date()
                    date_ho_val = datetime.strptime(original_data['date_sent_ho'], "%Y-%m-%d").date()
                    
                    with col1:
                        mn_issue_date = st.date_input("MN Issue Date *", value=issue_date_val)
                        _edit_opts = get_available_years()
                        _orig_fy_val = original_data.get('fiscal_year')
                        _orig_fy_val = int(_orig_fy_val) if pd.notna(_orig_fy_val) else fy
                        if _orig_fy_val not in _edit_opts:
                            _edit_opts = sorted(_edit_opts + [_orig_fy_val], reverse=True)
                        edit_exp_year = st.selectbox("Expenditure Year *", _edit_opts,
                                                     index=_edit_opts.index(_orig_fy_val),
                                                     key=f"edit_exp_year_{edit_id}")
                        st.text_input("Requester Name (Read-Only)", value=original_data['requester'], disabled=True)
                        mn_category = st.selectbox("MN Category *", ["R&M (Repair & Maintenance)", "C&C (Chemicals & Consumables)"], 
                                                   index=["R&M (Repair & Maintenance)", "C&C (Chemicals & Consumables)"].index(original_data['mn_category']))
                    with col2:
                        mn_no_new = st.text_input("MN Number * (e.g., DHK/001/26)", value=original_data['mn_number'])
                        selected_department = st.selectbox("Department *", departments, 
                                                           index=departments.index(original_data['department']))
                    with col3:
                        # --- ORIGINAL CODE (Lines 696-697) ---
                        # cost_areas_filtered = budgets[budgets['department'] == selected_department]['cost_area'].unique().tolist()
                        # area = st.selectbox("Cost Area *", sorted(cost_areas_filtered), 
                        #                    index=sorted(cost_areas_filtered).index(original_data['cost_area']))
                        
                        # --- UPDATED CODE ---
                        cost_areas_filtered = sorted(budgets[budgets['department'] == selected_department]['cost_area'].unique().tolist())
                        
                        # Check if the original cost area is still valid for the selected department
                        if original_data['cost_area'] in cost_areas_filtered:
                            default_index = cost_areas_filtered.index(original_data['cost_area'])
                        else:
                            default_index = 0  # Default to the first available area if department changed
                        
                        area = st.selectbox("Cost Area *", cost_areas_filtered, index=default_index)
                        location = st.text_input("Location *", value=original_data['location'])
                    
                    mn_particulars = st.text_area("MN Particulars/Detailed Description of Work * (Max 200 chars)", 
                                                  max_chars=200, value=original_data['mn_particulars'])

                    st.subheader("2. Financial & Procurement Details")
                    col_supp, col_curr, col_cost1, col_cost2 = st.columns(4)
                    with col_supp:
                        supplier_vendor = st.text_input("Supplier/Vendor *", value=original_data['supplier_vendor'])
                        supplier_type = st.selectbox("Supplier Type *", ["Local", "Foreign"], 
                                                     index=["Local", "Foreign"].index(original_data['supplier_type']))
                    currency_list = list(fx_rates.keys())
                    currency = col_curr.selectbox("Currency *", currency_list, index=currency_list.index(original_data['currency']))
                    col_curr.info(f"Rate: 1 {currency} = **{fx_rates.get(currency):.4f} BDT**")
                    with col_cost1:
                        foreign_spare_cost = st.number_input("Foreign Spare Cost *", min_value=0.0, format="%.2f", 
                                                             value=original_data['foreign_spare_cost'], key="edit_mn_fsc")
                        freight_fca_charges = st.number_input("Freight & FCA Charges *", min_value=0.0, format="%.2f", 
                                                              value=original_data['freight_fca_charges'], key="edit_mn_ffc")
                    with col_cost2:
                        local_cost_wo_vat_ait = st.number_input("Local Cost without VAT & AIT *", min_value=0.0, format="%.2f", 
                                                                value=original_data['local_cost_wo_vat_ait'], key="edit_mn_lcwa")
                        vat_ait = st.number_input("VAT & AIT *", min_value=0.0, format="%.2f", 
                                                  value=original_data['vat_ait'], key="edit_mn_va")
                        exchange_rate = fx_rates.get(currency, 1.0)
                        landed_total_cost_new = compute_landed_cost(foreign_spare_cost, customs_duty_pct, freight_fca_charges, exchange_rate, local_cost_wo_vat_ait, vat_ait)
                        st.markdown(f"**New Landed Total Cost (BDT):**")
                        st.markdown(f"## {landed_total_cost_new:,.2f}")
                        
                    st.subheader("3. Timeline & Remarks")
                    col_date, col_remarks = st.columns([1, 2])
                    with col_date:
                        date_sent_ho = st.date_input("Date of Sending To HO *", value=date_ho_val)
                    with col_remarks:
                        plant_remarks = st.text_area("Plant Remarks/Notes", value=original_data['plant_remarks'])

                    st.markdown("---")
                    save_button = st.form_submit_button("💾 Save Edited Request", type="primary")
                    cancel_button = st.form_submit_button("❌ Cancel Edit")                    
                    
                    if cancel_button:
                        st.session_state['show_admin_edit'] = False
                        st.session_state['edit_mn_id'] = None
                        st.rerun()

                    if save_button:
                        required_fields = [
                            (mn_no_new, "MN Number"), (mn_category, "MN Category"), (selected_department, "Department"), (area, "Cost Area"), 
                            (location, "Location"), (supplier_vendor, "Supplier/Vendor"), (supplier_type, "Supplier Type"), (currency, "Currency"),
                            (mn_particulars, "MN Particulars"), (date_sent_ho, "Date of Sending To HO")
                        ]
                        missing_fields = [label for value, label in required_fields if value is None or (isinstance(value, str) and not value.strip())]
                        if missing_fields or landed_total_cost_new <= 0:
                            error_msg = "⚠️ Please fill in all mandatory fields (*)."
                            if missing_fields: error_msg += f" Missing: {', '.join(missing_fields)}."
                            if landed_total_cost_new <= 0: error_msg += " Landed Total Cost must be greater than 0."
                            st.error(error_msg)
                            st.stop() 

                        if mn_no_new != original_data['mn_number']:
                            # 1. Update SQL to use named parameter :mn
                            query = "SELECT mn_number FROM requests WHERE mn_number = :mn"
                            
                            # 2. Pass parameter as a dictionary
                            params = {"mn": mn_no_new}
                            
                            # 3. Use the centralized load_data function
                            existing_mn_df = load_data(query, params=params)
                            
                            # 4. Check if the DataFrame is not empty
                            if not existing_mn_df.empty:
                                st.error(f"❌ Duplicate MN Error: An MN request with number **{mn_no_new}** already exists.")
                                st.stop()
                            
                        # An MN is charged to the Expenditure Year chosen on the form
                        edit_fy = int(edit_exp_year)
                        orig_fy = int(original_data['fiscal_year']) if pd.notna(original_data.get('fiscal_year')) else edit_fy
                        df_status, _, _, _ = calculate_status(edit_fy)
                        new_area_status = df_status[df_status['cost_area'] == area] if not df_status.empty else df_status
                        if new_area_status.empty:
                            st.error(f"⚠️ No budget exists for '{area}' in {edit_fy}. Set it up under Budget Setup & Import first.")
                            st.stop()
                        if area != original_cost_area or edit_fy != orig_fy:
                            new_area_remaining = new_area_status['Remaining Balance'].iloc[0]
                            if landed_total_cost_new > new_area_remaining:
                                st.error(f"⚠️ Budget Exceeded in new Cost Area! '{area}' only has **{new_area_remaining:,.2f} BDT** remaining.")
                                st.stop()
                        else:
                            current_remaining = new_area_status['Remaining Balance'].iloc[0]
                            available_after_removal = current_remaining + original_landed_cost
                            if landed_total_cost_new > available_after_removal:
                                st.error(f"⚠️ Budget Exceeded! '{area}' can only support an updated cost of up to **{available_after_removal:,.2f} BDT**.")
                                st.stop()

                        date_issue_str = mn_issue_date.strftime("%Y-%m-%d")
                        date_ho_str = date_sent_ho.strftime("%Y-%m-%d")
                        update_query = '''UPDATE requests SET
                            mn_number = :mn_no, 
                            mn_issue_date = :issue_date,
                            fiscal_year = :fy, 
                            cost_area = :area, 
                            estimated_cost = :est_cost,
                            mn_particulars = :particulars, 
                            mn_category = :category, 
                            department = :dept, 
                            location = :loc, 
                            supplier_vendor = :vendor, 
                            supplier_type = :s_type, 
                            currency = :curr, 
                            foreign_spare_cost = :f_cost, 
                            freight_fca_charges = :freight, 
                            customs_duty_rate = :customs, 
                            local_cost_wo_vat_ait = :local_cost, 
                            vat_ait = :vat, 
                            landed_total_cost = :landed, 
                            date_sent_ho = :ho_date, 
                            plant_remarks = :remarks
                        WHERE id = :id'''
                        
                        params = {
                            "mn_no": mn_no_new,
                            "issue_date": date_issue_str,
                            "fy": edit_fy,
                            "area": area,
                            "est_cost": landed_total_cost_new, # mapping to estimated_cost
                            "particulars": mn_particulars,
                            "category": mn_category,
                            "dept": selected_department,
                            "loc": location,
                            "vendor": supplier_vendor,
                            "s_type": supplier_type,
                            "curr": currency,
                            "f_cost": foreign_spare_cost,
                            "freight": freight_fca_charges,
                            "customs": customs_duty_pct,
                            "local_cost": local_cost_wo_vat_ait,
                            "vat": vat_ait,
                            "landed": landed_total_cost_new,
                            "ho_date": date_ho_str,
                            "remarks": plant_remarks,
                            "id": edit_id
                        }
                        
                        execute_query(update_query, params)
                        calculate_status.clear()
                        log_event("MN_ADMIN_EDIT", f"Request ID {edit_id} (MN: {mn_no_new}) was edited by admin.")
                        st.success(f"✅ Request ID **{edit_id}** (MN: {mn_no_new}) updated successfully!")
                        st.session_state['show_admin_edit'] = False
                        st.session_state['edit_mn_id'] = None
                        st.rerun()

            st.subheader("Filter Requests")
            col_filter_1, col_filter_2, col_filter_3 = st.columns(3)
            with col_filter_1:
                selected_status = st.multiselect("Filter by Status", requests_df['status'].unique(), default=[])
                selected_category = st.multiselect("Filter By MN Category", requests_df['mn_category'].unique(), default=[])
            with col_filter_2:
                selected_area = st.multiselect("Filter by Cost Center", requests_df['cost_area'].unique(), default=[])
            with col_filter_3:
                selected_supplier_type = st.multiselect("Filter by Supplier Type", requests_df['supplier_type'].unique(), default=[])

            filtered_df = requests_df.copy()
            if selected_status: filtered_df = filtered_df[filtered_df['status'].isin(selected_status)]
            if selected_category: filtered_df = filtered_df[filtered_df['mn_category'].isin(selected_category)]
            if selected_area: filtered_df = filtered_df[filtered_df['cost_area'].isin(selected_area)]
            if selected_supplier_type: filtered_df = filtered_df[filtered_df['supplier_type'].isin(selected_supplier_type)]
            
            st.markdown("---")
            st.subheader("All Request Fields")
            _all_cols = filtered_df.columns.tolist()
            with st.expander("🧱 Show / hide columns"):
                _vis_cols = st.multiselect("Columns to display", _all_cols, default=_all_cols, key="req_visible_cols")
            st.dataframe(filtered_df[_vis_cols] if _vis_cols else filtered_df, width='stretch')
            st.download_button(
                label="Download Filtered Requests CSV",
                data=filtered_df.to_csv(index=False).encode('utf-8'),
                file_name='filtered_requests.csv',
                mime='text/csv',
                key='download_requests'
            )

    # --- TAB 2: NEW REQUEST (MN) ---
    elif page_name == "New Request (MN)":

        st.session_state['show_mn_details'] = False
        st.session_state['show_admin_edit'] = False
        st.session_state['edit_mn_id'] = None
        _n = st.session_state.get('mn_form_nonce', 0)   # bumped after a successful submit to reset every field
        st.title("📝 Create New Management Notification")
        if fy != CURRENT_YEAR:
            st.warning(f"📅 Fiscal year {fy} is selected in the sidebar, so this entry defaults to {fy} "
                       f"(current year is {CURRENT_YEAR}). You can change the Expenditure Year field below.")

        budgets = load_data("SELECT cost_area, department, fiscal_year FROM budget_heads")
        config_data = load_data("SELECT key, value FROM exchange_config")
        config_dict = config_data.set_index('key')['value'].to_dict()
        
        fx_rates = {
            "BDT": 1.0, 
            "USD": config_dict.get('USD_rate', 110.00), 
            "EUR": config_dict.get('EUR_rate', 120.00),
            "GBP": config_dict.get('GBP_rate', 130.00),
            "INR": config_dict.get('INR_rate', 1.50),
            "Other": config_dict.get('OTHER_rate', 100.00)
        }
        customs_duty_pct = config_dict.get('CustomsDuty_pct', 0.05)

        if budgets.empty:
            st.warning("No Department or Cost Area data found. Please set up budgets first.")
            st.stop()
        
        # (departments / cost areas are filtered by the MN issue year further below)

        # Display persistent success/error message
        if st.session_state['mn_submission_result']:
            if st.session_state['mn_submission_status'] == 'success':
                st.success(st.session_state['mn_submission_result'])
            elif st.session_state['mn_submission_status'] == 'error':
                st.error(st.session_state['mn_submission_result'])
            # We no longer clear it immediately here to allow it to be visible after the rerun
        
        st.subheader("1. General & Categorization")
        col1, col2, col3 = st.columns(3)
        with col1:
            mn_issue_date = st.date_input("MN Issue Date *", value=datetime.now(), key=f"mn_issue_date_{_n}")
            _yr_opts = get_available_years()
            request_fy = st.selectbox(
                "Expenditure Year *", _yr_opts, index=_yr_opts.index(fy),
                key=f"mn_exp_year_{fy}_{_n}",
                help="The fiscal-year budget this MN is charged to. Defaults to the year selected in the sidebar.")
            if request_fy != CURRENT_YEAR:
                st.warning(f"⚠️ Recording under {request_fy}, not the current year ({CURRENT_YEAR}).")
            requester = st.text_input("Requester Name", value=st.session_state['username'], disabled=True)
            mn_category = st.selectbox("MN Category *", ["R&M (Repair & Maintenance)", "C&C (Chemicals & Consumables)"], index=None, key=f"mn_category_{_n}")
        with col2:
            mn_no = st.text_input("MN Number * (Format: DHK/001/2026)", key=f"mn_no_{_n}")
            budgets_fy = budgets[(budgets['fiscal_year'] == request_fy) & ~is_indent_head(budgets)]
            departments = sorted(budgets_fy['department'].unique().tolist())
            st.caption(f"💼 This MN will be charged to the **{request_fy}** budget.")
            if budgets_fy.empty:
                st.warning(f"No budget has been set up for {request_fy}.")
            selected_department = st.selectbox("Department *", departments, index=None, key=f"mn_dept_select_{_n}")
        with col3:
            cost_areas_filtered = []
            if selected_department:
                cost_areas_filtered = budgets_fy[budgets_fy['department'] == selected_department]['cost_area'].unique().tolist()
            area = st.selectbox("Cost Area *", sorted(cost_areas_filtered), index=None, key=f"mn_area_select_{_n}")
            location = st.text_input("Location *", key=f"mn_location_{_n}")
        mn_particulars = st.text_area("MN Particulars/Detailed Description of Work * (Max 200 chars)", max_chars=200, key=f"mn_particulars_{_n}")

        st.subheader("2. Financial & Procurement Details")
        col_supp, col_curr, col_cost1, col_cost2 = st.columns(4)
        with col_supp:
            supplier_vendor = st.text_input("Supplier/Vendor *", key=f"mn_vendor_{_n}")
            supplier_type = st.selectbox("Supplier Type *", ["Local", "Foreign"], index=None, key=f"mn_stype_{_n}")
        with col_curr:
            currency = st.selectbox("Currency *", list(fx_rates.keys()), index=0, key=f"mn_currency_{_n}")
            st.info(f"Rate: 1 {currency} = **{fx_rates.get(currency):.4f} BDT**")
        with col_cost1:
            foreign_spare_cost = st.number_input("Foreign Spare Cost *", min_value=0.0, format="%.2f", value=0.0, key=f"mn_fsc_{_n}")
            freight_fca_charges = st.number_input("Freight & FCA Charges *", min_value=0.0, format="%.2f", value=0.0, key=f"mn_ffc_{_n}")
        with col_cost2:
            local_cost_wo_vat_ait = st.number_input("Local Cost without VAT & AIT *", min_value=0.0, format="%.2f", value=0.0, key=f"mn_lcwa_{_n}")
            vat_ait = st.number_input("VAT & AIT *", min_value=0.0, format="%.2f", value=0.0, key=f"mn_va_{_n}")
            exchange_rate = fx_rates.get(currency, 1.0)
            landed_total_cost = compute_landed_cost(foreign_spare_cost, customs_duty_pct, freight_fca_charges, exchange_rate, local_cost_wo_vat_ait, vat_ait)
            st.markdown(f"**Calculated Landed Total Cost (BDT):**")
            st.markdown(f"## {landed_total_cost:,.2f}")
            st.caption(f"*(Duty Rate: {customs_duty_pct:.2%} | {currency} Rate: {exchange_rate:.4f} BDT)*")

        st.subheader("3. Timeline & Remarks")
        col_date, col_remarks = st.columns([1, 2])
        with col_date:
            date_sent_ho = st.date_input("Date of Sending To HO *", value=datetime.now(), key=f"mn_ho_date_{_n}")
        with col_remarks:
            plant_remarks = st.text_area("Plant Remarks/Notes", key=f"mn_remarks_{_n}")
        
        st.subheader("4. Document Attachment")
        uploaded_file = st.file_uploader("Upload PDF Copy * (Max 1MB)", type=["pdf"], key=f"mn_pdf_{_n}")
        
        # 2. Size Validation logic (1MB = 1,048,576 bytes)
        MAX_FILE_SIZE = 1 * 1024 * 1024 
        
        if uploaded_file:
            if uploaded_file.size > MAX_FILE_SIZE:
                st.error("⚠️ File is too large! Please upload a PDF smaller than 1MB.")
                uploaded_file = None # Reset the file variable
        
        with st.form("mn_submission_form"):
            st.markdown("*Fields marked with a * or ** are mandatory.")
            st.markdown("---")
            submitted = st.form_submit_button("Submit New Request", type="primary")
            if st.session_state['mn_submission_result']:
                if st.session_state['mn_submission_status'] == 'success':
                    st.success(st.session_state['mn_submission_result'])
                elif st.session_state['mn_submission_status'] == 'error':
                    st.error(st.session_state['mn_submission_result'])   
                    # Ensure validation:
            if submitted:
                # 1. MN Number Regex Validation
                # Pattern explains: 3 uppercase letters / 3 digits / 4 digits
                mn_pattern = r"^[A-Z]{3}/\d{3}/\d{4}$"
                
                if not mn_no:
                    st.error("MN Number is required.")
                    st.stop()
                elif not re.match(mn_pattern, mn_no):
                    st.error("❌ Invalid MN Number format! Please use 'AAA/000/0000' (e.g., DHK/001/2026).")
                    st.stop()
                else:
                    # 2. Existing validation for other fields
                    required_fields = [
                        (mn_no, "MN Number"), (mn_category, "MN Category"), (selected_department, "Department"), 
                        (area, "Cost Area"), (location, "Location"), (supplier_vendor, "Supplier/Vendor"), 
                        (supplier_type, "Supplier Type"), (currency, "Currency"), (mn_particulars, "MN Particulars"), 
                        (date_sent_ho, "Date of Sending To HO"), (uploaded_file, "PDF Copy")
                    ]
                missing_fields = [label for value, label in required_fields if value is None or (isinstance(value, str) and not value.strip())]
                
                # Reset previous result on new attempt
                st.session_state['mn_submission_result'] = None
                st.session_state['mn_submission_status'] = None

                if missing_fields or landed_total_cost <= 0:
                    error_msg = "⚠️ Please fill in all mandatory fields (*)."
                    if missing_fields: error_msg += f" Missing: {', '.join(missing_fields)}."
                    if landed_total_cost <= 0: error_msg += " Landed Total Cost must be greater than 0."
                    st.session_state['mn_submission_result'] = error_msg
                    st.session_state['mn_submission_status'] = 'error'
                    st.rerun()
                
                # Check for Duplicate MN Request
                # 1. Update query to use named parameter :mn
                query = "SELECT mn_number FROM requests WHERE mn_number = :mn"
                
                # 2. Define the parameter in a dictionary
                params = {"mn": mn_no}
                
                # 3. Use the centralized load_data function (which returns a DataFrame)
                existing_mn_df = load_data(query, params=params)
                
                # 4. Check if the DataFrame contains any rows
                if not existing_mn_df.empty:
                    st.session_state['mn_submission_result'] = f"❌ Duplicate Submission Error: MN {mn_no} already exists."
                    st.session_state['mn_submission_status'] = 'error'
                    st.rerun()
                    
                df_status, _, _, _ = calculate_status(request_fy)
                target_area = df_status[df_status['cost_area'] == area] if not df_status.empty else df_status
                if target_area.empty:
                    st.session_state['mn_submission_result'] = f"⚠️ No {request_fy} budget exists for '{area}'. Set it up under Budget Setup & Import first."
                    st.session_state['mn_submission_status'] = 'error'
                    st.rerun()
                curr_remaining = target_area['Remaining Balance'].iloc[0]
                if landed_total_cost > curr_remaining:
                    st.session_state['mn_submission_result'] = f"⚠️ Budget Exceeded! '{area}' only has **{curr_remaining:,.2f} BDT** remaining."
                    st.session_state['mn_submission_status'] = 'error'
                    st.rerun()
                    
                if uploaded_file:
                    pdf_file_path = None
                    # Construct a unique file path
                    file_path_in_bucket = f"mn_attachments/{mn_no}_{datetime.now().strftime('%Y%m%d%H%M')}.pdf"
                    
                    try:
                        supabase.storage.from_("mn_files").upload(
                            path=file_path_in_bucket, 
                            file=uploaded_file.getvalue(),
                            file_options={"content-type": "application/pdf"}
                        )  
                        # Add file_path to your params for the INSERT query
                        
                        pdf_file_path = file_path_in_bucket
                    except Exception as e:
                        st.error(f"Failed to upload document: {e}")
                        st.stop()            
                        
                date_issue_str = mn_issue_date.strftime("%Y-%m-%d")
                date_ho_str = date_sent_ho.strftime("%Y-%m-%d")
                
                # 1. Update Query with named placeholders
                query = '''INSERT INTO requests (
                            mn_number, mn_issue_date, date_logged, requester, cost_area, estimated_cost, 
                            status, mn_particulars, mn_category, department, location, 
                            supplier_vendor, supplier_type, currency, foreign_spare_cost, 
                            freight_fca_charges, customs_duty_rate, local_cost_wo_vat_ait, 
                            vat_ait, landed_total_cost, date_sent_ho, plant_remarks, pdf_file_path, fiscal_year
                        ) VALUES (
                            :mn_no, :issue_date, :logged, :req, :area, :est_cost, 
                            :status, :particulars, :cat, :dept, :loc, 
                            :vendor, :s_type, :curr, :f_spare, 
                            :freight, :customs, :local_cost, 
                            :vat, :landed, :ho_date, :remarks, :pdf_path, :fy
                        )'''
                
                # 2. Convert params to a Dictionary
                params = {
                    "mn_no": mn_no,
                    "issue_date": date_issue_str,
                    "logged": datetime.now().strftime("%Y-%m-%d"),
                    "req": requester,
                    "area": area,
                    "est_cost": landed_total_cost,
                    "status": "Pending",
                    "particulars": mn_particulars,
                    "cat": mn_category,
                    "dept": selected_department,
                    "loc": location,
                    "vendor": supplier_vendor,
                    "s_type": supplier_type,
                    "curr": currency,
                    "f_spare": foreign_spare_cost,
                    "freight": freight_fca_charges,
                    "customs": customs_duty_pct,
                    "local_cost": local_cost_wo_vat_ait,
                    "vat": vat_ait,
                    "landed": landed_total_cost,
                    "ho_date": date_ho_str,
                    "remarks": plant_remarks,
                    "pdf_path": pdf_file_path,
                    "fy": request_fy,
                }

                # 3. Execute with dictionary
                execute_query(query, params)
                log_event("MN_SUBMISSION", f"New MN {params['mn_no']} submitted with PDF attachment.")
                calculate_status.clear()
                st.session_state['mn_submission_result'] = f"✅ MN Request Successful: Request **{mn_no}** submitted successfully!"
                st.session_state['mn_submission_status'] = 'success'
                st.session_state['mn_form_nonce'] = _n + 1   # every field starts empty again
                st.rerun()

    # --- MN TEMPLATE & PRINT ---
    elif page_name == "MN Template & Print":
        st.session_state['mn_submission_result'] = None
        st.session_state['mn_submission_status'] = None
        st.session_state['show_mn_details'] = False
        st.session_state['show_admin_edit'] = False
        st.session_state['edit_mn_id'] = None

        st.title("🖨️ MN Template & Print")
        st.caption("Fill in the marked fields of the Procurement Approval & Comparative Statement template. "
                   "The totals are calculated for you; download the finished letter as PDF and print it.")

        with st.expander("Prefill from an existing MN (optional)"):
            _mnl = load_data("SELECT mn_number FROM requests WHERE fiscal_year = :fy ORDER BY mn_number", {"fy": fy})
            if _mnl.empty:
                st.info(f"No MNs recorded for {fy}.")
            else:
                _pick = st.selectbox("MN number", _mnl['mn_number'].tolist(), key="mnt_prefill_pick")
                st.button("Load into form", on_click=_prefill_mnt, args=(_pick,), key="mnt_prefill_btn")
                st.caption("Fills the item, machine/location, vendor 1, currency and initiator fields. You can still edit them.")

        st.subheader("1. Letter Details")
        a1, a2, a3 = st.columns(3)
        mnt_date = a1.date_input("Date *", value=date.today(), key="mnt_date")
        mnt_authority = a2.text_input("Approving Authority Designation *", placeholder="e.g. Sr. Plant Manager", key="mnt_authority")
        mnt_company = a3.text_input("Company Name *", value="Transcom Beverages Limited", key="mnt_company")
        b1, b2 = st.columns(2)
        mnt_item = b1.text_input("Item Name *", key="mnt_item")
        mnt_machine = b2.text_input("Machine / Line / Department Name *", key="mnt_machine")
        mnt_just = st.text_area("Operational justification", key="mnt_just",
                                placeholder="e.g. The existing unit is out of order and requires immediate replacement to ensure smooth operation, "
                                            "while additional units will be kept in stock as spares to minimize future downtime.")
        s1, s2 = st.columns(2)
        mnt_nsup = s1.number_input("Number of suppliers quoted *", min_value=1, value=3, step=1, key="mnt_nsup")
        mnt_bench = s2.text_input("OEM / benchmark *", value="OEM", key="mnt_bench")

        st.subheader("2. Comparative Statement")
        vcols = st.columns(3)
        _vdef = [("Vendor 1", "BDT"), ("Vendor 2", "BDT"), ("OEM / Reference Vendor", "USD")]
        vendors = []
        for _i, _c in enumerate(vcols):
            with _c:
                _nm = st.text_input(f"{_vdef[_i][0]} name", key=f"mnt_v{_i}_name")
                _cu = st.text_input(f"{_vdef[_i][0]} currency", value=_vdef[_i][1], key=f"mnt_v{_i}_cur")
                vendors.append({"name": _nm, "currency": _cu.strip().upper() or "BDT"})
        st.markdown("**Items** (add a row for each additional item; leave unquoted prices at 0)")
        _blank = pd.DataFrame([{"Item Name": "", "Model No.": "", "Brand": "", "Origin": "", "Qty": 1.0,
                                "Vendor 1 Unit Price": 0.0, "Vendor 2 Unit Price": 0.0, "OEM Unit Price": 0.0}])
        _money = lambda t: st.column_config.NumberColumn(t, min_value=0.0, format="%.2f")
        items_df = st.data_editor(_blank, num_rows="dynamic", width='stretch', key="mnt_items", column_config={
            "Qty": st.column_config.NumberColumn("Qty", min_value=0.0, format="%g"),
            "Vendor 1 Unit Price": _money("Vendor 1 Unit Price"), "Vendor 2 Unit Price": _money("Vendor 2 Unit Price"),
            "OEM Unit Price": _money("OEM Unit Price")})
        d1c, d2c, d3c, d4c = st.columns(4)
        mnt_disc = [d1c.number_input("Special discount - Vendor 1", min_value=0.0, format="%.2f", key="mnt_disc0"),
                    d2c.number_input("Special discount - Vendor 2", min_value=0.0, format="%.2f", key="mnt_disc1"),
                    d3c.number_input("Special discount - OEM / Reference", min_value=0.0, format="%.2f", key="mnt_disc2")]
        mnt_vat = d4c.number_input("VAT %", min_value=0.0, max_value=100.0, value=10.0, format="%.2f", key="mnt_vat")

        _cell = lambda v: "" if v is None or (isinstance(v, float) and pd.isna(v)) else str(v).strip()
        _num = lambda v: 0.0 if v is None or (isinstance(v, float) and pd.isna(v)) else float(v)
        mnt_items = []
        for _, _r in items_df.iterrows():
            if not _cell(_r.get("Item Name")):
                continue
            mnt_items.append({"item": _cell(_r.get("Item Name")), "model": _cell(_r.get("Model No.")),
                              "brand": _cell(_r.get("Brand")), "origin": _cell(_r.get("Origin")), "qty": _num(_r.get("Qty")),
                              "prices": [_num(_r.get("Vendor 1 Unit Price")), _num(_r.get("Vendor 2 Unit Price")), _num(_r.get("OEM Unit Price"))]})
        comp = compute_comparative(mnt_items, mnt_disc, mnt_vat)

        _vn = [(v["name"] or f"Vendor {i + 1}") for i, v in enumerate(vendors)]
        _vn[2] = vendors[2]["name"] or "OEM / Reference Vendor"
        if mnt_items:
            _rows = []
            for _i, _r in enumerate(comp["rows"], 1):
                _rows.append({"Sl": f"{_i:02d}", "Item": _r["item"], "Qty": _r["qty"],
                              "V1 Unit": _r["prices"][0], "V1 Total": _r["totals"][0],
                              "V2 Unit": _r["prices"][1], "V2 Total": _r["totals"][1],
                              "OEM Unit": _r["prices"][2], "OEM Total": _r["totals"][2]})
            for _lbl, _k in (("Sub Total", "sub"), ("Less: Special Discount", "disc"), ("Total After Discount", "after"),
                             (f"VAT ({mnt_vat:g}%)", "vat"), ("Grand Total", "grand")):
                _rows.append({"Sl": "", "Item": _lbl, "Qty": None,
                              "V1 Unit": None, "V1 Total": comp["vendors"][0][_k], "V2 Unit": None, "V2 Total": comp["vendors"][1][_k],
                              "OEM Unit": None, "OEM Total": comp["vendors"][2][_k]})
            st.caption(f"Preview - V1: {_vn[0]} ({vendors[0]['currency']}) · V2: {_vn[1]} ({vendors[1]['currency']}) · OEM: {_vn[2]} ({vendors[2]['currency']})")
            _fmt = {c: "{:,.2f}" for c in ["V1 Unit", "V1 Total", "V2 Unit", "V2 Total", "OEM Unit", "OEM Total"]}
            st.dataframe(pd.DataFrame(_rows).style.format(_fmt, na_rep=""), hide_index=True, width='stretch')

        st.subheader("3. Recommendation")
        r1, r2, r3 = st.columns(3)
        mnt_sel = r1.selectbox("Recommended vendor *", _vn, key="mnt_sel_vendor")
        mnt_warranty = r2.text_input("Warranty duration", value="1-year", key="mnt_warranty")
        mnt_vatmode = r3.selectbox("Amount in words is", ["Including", "Excluding"], key="mnt_vatmode")
        _si = _vn.index(mnt_sel)
        _amt = comp["vendors"][_si]["grand"] if mnt_vatmode == "Including" else comp["vendors"][_si]["after"]
        _words_auto = amount_in_words(_amt, vendors[_si]["currency"])
        mnt_words = st.text_input("Total amount in words (auto-filled, editable)", value=_words_auto,
                                  key=f"mnt_words_{hashlib.md5(_words_auto.encode()).hexdigest()[:8]}")

        st.subheader("4. Negotiation Team Members")
        mnt_team = []
        for _i in range(4):
            _t1, _t2 = st.columns(2)
            _tn = _t1.text_input(f"Member {_i + 1} - name", key=f"mnt_t{_i}_name")
            _td = _t2.text_input(f"Member {_i + 1} - designation", key=f"mnt_t{_i}_desg",
                                 placeholder="e.g. Electrical Engineer – Maintenance")
            if _tn.strip():
                mnt_team.append((_tn.strip(), _td.strip()))

        st.subheader("5. Initiator")
        i1, i2, i3 = st.columns(3)
        mnt_init = (i1.text_input("Initiator name *", key="mnt_init_name"),
                    i2.text_input("Designation", key="mnt_init_desg", placeholder="e.g. Asst. Manager – Preform"),
                    i3.text_input("Department / Plant name", key="mnt_init_dept"))

        st.markdown("---")
        _missing = [lbl for ok, lbl in [(mnt_authority.strip(), "Approving Authority"), (mnt_company.strip(), "Company Name"),
                                        (mnt_item.strip(), "Item Name"), (mnt_machine.strip(), "Machine / Line / Department"),
                                        (mnt_bench.strip(), "OEM / benchmark"), (mnt_items, "at least one item row"),
                                        (mnt_init[0].strip(), "Initiator name")] if not ok]
        if mnt_items and not any(p > 0 for it in mnt_items for p in it["prices"]):
            _missing.append("at least one unit price")
        if _missing:
            st.info("To generate the PDF, please fill in: " + ", ".join(_missing) + ".")
        else:
            _data = {"date": mnt_date.strftime("%d.%m.%Y"), "authority": mnt_authority.strip(), "company": mnt_company.strip(),
                     "item_name": mnt_item.strip(), "machine": mnt_machine.strip(), "justification": mnt_just.strip(),
                     "n_suppliers": str(int(mnt_nsup)), "benchmark": mnt_bench.strip(), "vendors": vendors, "items": mnt_items,
                     "discounts": mnt_disc, "vat_pct": mnt_vat, "selected_vendor": mnt_sel, "warranty": mnt_warranty.strip(),
                     "words": mnt_words.strip(), "vat_mode": mnt_vatmode, "team": mnt_team, "initiator": mnt_init}
            try:
                _pdf = build_mn_template_pdf(_data, get_template_logo_bytes())
                _fn = re.sub(r"[^A-Za-z0-9]+", "_", mnt_item.strip())[:40].strip("_") or "MN"
                st.download_button("📥 Download MN as PDF (print-ready)", data=_pdf, type="primary",
                                   file_name=f"MN_Comparative_Statement_{_fn}_{mnt_date:%Y%m%d}.pdf", mime="application/pdf",
                                   key="mnt_download")
            except ImportError:
                st.error("PDF export needs the 'reportlab' package. Add 'reportlab' to requirements.txt.")

    # --- TAB 3: BUDGET BALANCE SHEET ---
    elif page_name == "Budget Balance Sheet":
        # Reset unrelated session states
        st.session_state['mn_submission_result'] = None
        st.session_state['mn_submission_status'] = None
        st.session_state['show_mn_details'] = False
        st.session_state['show_admin_edit'] = False
        st.session_state['edit_mn_id'] = None

        # Initialize local session states for drill-down
        if 'bb_selected_status' not in st.session_state:
            st.session_state.bb_selected_status = None
        if 'bb_selected_mn' not in st.session_state:
            st.session_state.bb_selected_mn = None

        st.title(f"📊 Budget Balance Sheet (Departmental Subtotals) – FY {fy}")
        if st.button("🖨️ Generate Printable Balance Sheet (PDF)", type="primary", key="btn_bs_print") or st.session_state.pop('open_bs_print', False):
            balance_sheet_print_dialog(fy)
        
        # Fetch data
        df_status, total_budget, total_spent, remaining = calculate_status(fy)
    
        if df_status.empty:
            st.info(f"No budget data found for {fy}.")
            st.stop()

        # --- 1. FINANCIAL BAR CHART ---
        st.subheader("Budget vs. Expenditure Overview")
        total_approved = df_status['MN_approved'].sum()
        chart_df = pd.DataFrame({
            "Metric": ["Total Budget", "MN Issued (Utilized)", "MN Approved", "Remaining Budget"],
            "Amount (BDT)": [total_budget, total_spent, total_approved, remaining]
        })
        
        fig_bar = px.bar(
            chart_df, 
            x="Metric", 
            y="Amount (BDT)", 
            color="Metric",
            text="Amount (BDT)",
            color_discrete_map={
                "Total Budget": "#008080", 
                "MN Issued (Utilized)": "#FFA500", 
                "MN Approved": "#2ECC71", 
                "Remaining Budget": "#E74C3C"
            }
        )
        fig_bar.update_traces(texttemplate='%{text:,.2s}', textposition='outside')
        fig_bar.update_layout(showlegend=False, height=450, margin=dict(t=30))
        st.plotly_chart(fig_bar, use_container_width=True)

        st.markdown("---")

        # --- 2. MN REQUEST STATUS SUMMARY & DRILL-DOWN ---
        st.subheader("MN Request Status Summary")
        status_raw = load_data("SELECT status, mn_number, landed_total_cost FROM requests WHERE fiscal_year = :fy ORDER BY mn_number ASC", {"fy": fy})
        
        if not status_raw.empty:
            counts = status_raw['status'].value_counts().reset_index()
            counts.columns = ['Status', 'Count']
            
            sc1, sc2 = st.columns([1, 1])
            
            with sc1:
                # Pie Chart
                _details = {}
                for _stn, _g in status_raw.groupby('status'):
                    _details[str(_stn)] = {"count": int(len(_g)),
                                           "amount": float(pd.to_numeric(_g['landed_total_cost'], errors='coerce').fillna(0).sum()),
                                           "mns": _g['mn_number'].astype(str).tolist()}
                render_pie_with_popup(counts, _details)
                st.caption("Click a segment to see its MN numbers.")

            with sc2:
                # Metrics with "link-like" buttons
                st.write("**Click a number to view MNs:**")
                for _, row in counts.iterrows():
                    # Display metric and a button for drill-down
                    col_m, col_b = st.columns([2, 3])
                    col_m.metric(row['Status'], row['Count'])
                    if col_b.button(f"List {row['Status']} MNs", key=f"drill_{row['Status']}"):
                        st.session_state.bb_selected_status = row['Status']
                        st.session_state.bb_selected_mn = None # Reset MN choice

            # Drill-down view
            if st.session_state.bb_selected_status:
                st.markdown(f"### MNs for Status: `{st.session_state.bb_selected_status}`")
                mn_list = status_raw[status_raw['status'] == st.session_state.bb_selected_status]['mn_number'].tolist()
                
                sel_mn = st.selectbox("Select an MN number for overview", ["-- Select --"] + mn_list)
                if sel_mn != "-- Select --":
                    mn_full = load_data("SELECT * FROM requests WHERE mn_number = :mn", {"mn": sel_mn})
                    if not mn_full.empty:
                        d = mn_full.iloc[0]
                        with st.container(border=True):
                            st.markdown(f"#### Overview: {sel_mn}")
                            c_a, c_b = st.columns(2)
                            c_a.write(f"**Requester:** {d['requester']}")
                            c_a.write(f"**Dept:** {d['department']}")
                            c_a.write(f"**Cost Area:** {d['cost_area']}")
                            c_b.write(f"**Est. Cost:** BDT {d['estimated_cost']:,.2f}")
                            c_b.write(f"**Date Logged:** {d['date_logged']}")
                            c_b.write(f"**Category:** {d['mn_category']}")
                            st.write(f"**Particulars:** {d['mn_particulars']}")
                
                if st.button("Close Drill-down"):
                    st.session_state.bb_selected_status = None
                    st.rerun()

        else:
            st.info("No MN requests recorded yet.")

        st.markdown("---")

        # --- 3. DETAILED BREAKDOWN TABLE ---
        st.subheader("Detailed Departmental Breakdown")
        df_status = df_status.rename(columns={
            'total_budget': 'Total Budget',
            'Total Utilized Cost': 'MN_issued',
            'Remaining Balance': 'Remaining Budget'
        })

        display_cols = ['department', 'cost_area', 'Total Budget', 'MN_issued', 'MN_approved', 'Remaining Budget']
        df_display = df_status[display_cols].copy()

        val_cols = ['Total Budget', 'MN_issued', 'MN_approved', 'Remaining Budget']
        df_subtotal = df_display.groupby('department', as_index=False)[val_cols].sum()
        df_subtotal['cost_area'] = '--- SUBTOTAL ---'

        final_df = pd.concat([df_display, df_subtotal], ignore_index=True)
        final_df = final_df.sort_values(by=['department', 'cost_area'], ascending=[True, True])
        final_df = final_df.rename(columns={'department': 'Department'})

        def style_balance_sheet(row):
            if row['cost_area'] == '--- SUBTOTAL ---':
                return ['font-weight: bold; background-color: #f0f2f6'] * len(row)
            return [''] * len(row)

        styled_df = final_df.style.apply(style_balance_sheet, axis=1).format({
            'Total Budget': 'BDT {:,.2f}',
            'MN_issued': 'BDT {:,.2f}',
            'MN_approved': 'BDT {:,.2f}',
            'Remaining Budget': 'BDT {:,.2f}'
        })

        st.dataframe(styled_df, use_container_width=True, hide_index=True)

        st.download_button(
            label="Download Balance Sheet CSV",
            data=final_df.to_csv(index=False).encode('utf-8'),
            file_name=f'budget_balance_sheet_{fy}.csv',
            mime='text/csv'
        )

        # --- INDENT FINANCIAL SUMMARY ---
        st.markdown("---")
        st.subheader(f"🛒 Indent Financial Summary – FY {fy}")
        _isum = get_indent_summary(fy)
        _ifund = get_indent_fund(fy)
        if _isum['Items'].sum() == 0 and not _ifund['has_head']:
            st.info(f"No indent activity or indent budget recorded for {fy}.")
        else:
            ic1, ic2, ic3, ic4 = st.columns(4)
            ic1.metric("Indents Raised", int(_isum.loc[0, 'Indents']), f"{_isum.loc[0, 'Amount (BDT)']:,.0f} BDT", delta_color="off")
            ic2.metric("Purchased", int(_isum.loc[1, 'Indents']), f"{_isum.loc[1, 'Amount (BDT)']:,.0f} BDT", delta_color="off")
            ic3.metric("Not Purchased", int(_isum.loc[2, 'Indents']), f"{_isum.loc[2, 'Amount (BDT)']:,.0f} BDT", delta_color="off")
            ic4.metric("Indent Fund Remaining", f"{_ifund['remaining']:,.0f} BDT",
                       f"of {_ifund['budget']:,.0f} BDT budget", delta_color="off")
            st.dataframe(_isum.style.format({'Amount (BDT)': '{:,.2f}'}), hide_index=True, width='stretch')
            st.caption("Amounts are the estimated value of the indent items (quantity x rate). "
                       f"Actual purchases billed under this budget head: {_ifund['spent']:,.2f} BDT "
                       f"(cash {_ifund['cash']:,.2f}, cheque {_ifund['cheque']:,.2f}).")
            _fig_i = px.bar(_isum.iloc[1:], x='Status', y='Amount (BDT)', color='Status', text_auto=',.0f')
            _fig_i.update_layout(height=320, margin=dict(t=20), showlegend=False)
            st.plotly_chart(_fig_i, use_container_width=True)

        # --- 4. YEAR-OVER-YEAR COMPARISON ---
        st.markdown("---")
        st.subheader("📈 Year-over-Year Comparison")
        yoy_rows, dept_rows = [], []
        for y in sorted(get_available_years()):
            df_y, tb_y, ts_y, rem_y = calculate_status(y)
            if df_y.empty:
                continue
            yoy_rows.append({
                "Year": str(y), "Total Budget": tb_y, "MN_issued": ts_y,
                "MN_approved": df_y['MN_approved'].sum(), "Remaining Budget": rem_y,
                "Utilization %": (ts_y / tb_y * 100) if tb_y else 0
            })
            d = df_y.groupby('department', as_index=False)[['total_budget', 'Total Utilized Cost']].sum()
            d['Year'] = str(y)
            dept_rows.append(d)

        if yoy_rows:
            yoy_df = pd.DataFrame(yoy_rows)
            st.dataframe(
                yoy_df.style.format({
                    'Total Budget': 'BDT {:,.2f}', 'MN_issued': 'BDT {:,.2f}',
                    'MN_approved': 'BDT {:,.2f}', 'Remaining Budget': 'BDT {:,.2f}',
                    'Utilization %': '{:.1f}%'
                }),
                use_container_width=True, hide_index=True
            )
            yoy_long = yoy_df.melt(id_vars='Year', value_vars=['Total Budget', 'MN_issued', 'MN_approved'],
                                   var_name='Metric', value_name='Amount (BDT)')
            fig_yoy = px.bar(yoy_long, x='Year', y='Amount (BDT)', color='Metric', barmode='group')
            fig_yoy.update_layout(height=400, margin=dict(t=30))
            st.plotly_chart(fig_yoy, use_container_width=True)

            dept_all = pd.concat(dept_rows, ignore_index=True)
            fig_dept = px.bar(dept_all, x='department', y='Total Utilized Cost', color='Year',
                              barmode='group', title="Utilized Cost by Department, by Year")
            fig_dept.update_layout(height=400, margin=dict(t=50))
            st.plotly_chart(fig_dept, use_container_width=True)
        else:
            st.info("No year-wise data to compare yet.")
    elif page_name == "Message Board":
        message_board()
    elif page_name == "LC/PO & Payment Tracker":
        st.session_state['mn_submission_result'] = None
        st.session_state['mn_submission_status'] = None
        st.session_state['show_admin_edit'] = False
        st.session_state['edit_mn_id'] = None
            
        st.title("💰 LC/PO & Payment Tracker")
        st.markdown("Track the procurement and payment progress for **Finance Approved** MN Requests.")
        
        # 1. Fetch Finance Approved Requests
        approved_requests = load_data("""
            SELECT mn_number, mn_particulars, cost_area, supplier_vendor, date_sent_ho, supplier_type
            FROM requests 
            WHERE status IN ('Finance Approved', 'PO Issued') 
            ORDER BY date_sent_ho DESC
        """)
        
        if approved_requests.empty:
            st.info("No MN requests are currently at the 'Finance Approved' or 'PO Issued' stage for tracking.")
            st.session_state['show_mn_details'] = False # Ensure details are hidden if no data exists
            st.stop()
            
        # Add a blank option to force selection
        mn_options = ['--- Select an MN Reference ID ---'] + approved_requests['mn_number'].tolist()
        
        # 2. MN Selection Form
        with st.form("mn_tracker_select_form"):
            col_select, col_button = st.columns([3, 1])
            selected_mn = col_select.selectbox("Select MN Reference ID to Track/Update *", mn_options, index=0, key="tracker_mn_select")
            
            is_mn_selected = selected_mn != '--- Select an MN Reference ID ---'
            
            # Button to trigger details visibility
            if col_button.form_submit_button("Show Details", type="primary"):
                if is_mn_selected:
                    st.session_state['show_mn_details'] = True
                else:
                    st.session_state['show_mn_details'] = False
                    st.error("Please select a valid MN Reference ID.")
            
            # Only proceed with complex fetching and rendering if the MN is selected AND the details flag is set
            if st.session_state['show_mn_details'] and is_mn_selected:
                
                # 1. Update SQL to use :mn (PostgreSQL/SQLAlchemy style)
                query = "SELECT * FROM lc_po_tracker WHERE mn_number = :mn"
                
                # 2. Pass the parameter as a dictionary
                params = {"mn": selected_mn}
                
                # 3. Use the load_data function with the dictionary
                tracker_df = load_data(query, params=params)
                
                tracker_data = {}
                if not tracker_df.empty:
                    tracker_data = tracker_df.iloc[0].to_dict()
                
                request_data = approved_requests[approved_requests['mn_number'] == selected_mn].iloc[0].to_dict()
                
                # Helper function to safely convert DB string date to date object
                def safe_date_input(key, default_date_str=None):
                    if tracker_data.get(key):
                        try:
                            # Use default value if parsing fails
                            return datetime.strptime(tracker_data[key], "%Y-%m-%d").date()
                        except ValueError:
                            pass
                    
                    # Use today's date if no default string is provided and conversion failed
                    if default_date_str == str(date.today()):
                        return date.today()
                        
                    return None
                    
                # --- START DISPLAYING DETAILS AND INPUT FIELDS ---
                st.markdown("---")
                st.subheader("Selected MN Details")
                
                col_d1, col_d2, col_d3 = st.columns(3)
                col_d1.info(f"**Cost Area:** {request_data.get('cost_area')}")
                col_d2.info(f"**Supplier:** {request_data.get('supplier_vendor')}")
                col_d3.info(f"**Supplier Type:** {request_data.get('supplier_type')}")
                st.markdown(f"**MN Particulars:** *{request_data.get('mn_particulars')}*")

                st.markdown("---")
                st.subheader("Procurement & Payment Inputs")
                
                # --- INPUT FIELDS ---
                col1, col2 = st.columns(2)
                
                # Procurement/LC Details
                lc_po_nr = col1.text_input("LC Nr. / PO Nr.", value=tracker_data.get('lc_po_nr', ''))
                lc_po_date_val = safe_date_input('lc_po_date')
                lc_po_date = col2.date_input("Date of LC/PO", value=lc_po_date_val, key="lc_po_date", disabled=not is_mn_selected)
                
                col3, col4 = st.columns(2)
                eta_shipment_val = safe_date_input('eta_shipment_delivery')
                eta_shipment = col3.date_input("ETA Shipment/Delivery Date", value=eta_shipment_val, key="mn_eta", disabled=not is_mn_selected)
                
                delivery_completed = col4.selectbox("Delivery Completed?", 
                                                    options=['No', 'Yes'], 
                                                    index=['No', 'Yes'].index(tracker_data.get('delivery_completed', 'No')),
                                                    key="delivery_completed_select", disabled=not is_mn_selected)
                
                date_of_delivery_val = safe_date_input('date_of_delivery')
                date_of_delivery = st.date_input("Date of Delivery", value=date_of_delivery_val, key="mn_delivery_date", disabled=not is_mn_selected)
                
                commercial_remarks = st.text_area("Commercial / Store Remarks", value=tracker_data.get('commercial_store_remarks', ''), disabled=not is_mn_selected)
                
                st.markdown("---")
                
                # Delay Calculation (LC/PO Date - Date Sent HO)
                delay_days = 0
                date_ho = datetime.strptime(request_data['date_sent_ho'], "%Y-%m-%d").date()
                if lc_po_date:
                    delay_days = (lc_po_date - date_ho).days
                    st.info(f"Calculated Delay: **{delay_days} days** (LC/PO Date to Date Sent HO)")
                else:
                    st.info("Delay will be calculated once the LC/PO Date is entered.")

                st.markdown("---")
                
                # Payment Details
                st.subheader("Bill & Payment Tracking")
                
                col5, col6 = st.columns(2)
                
                # Local Supplier Specific Field
                # CHANGED: "Bill Submitted by Vendor" is now a Yes/No option for Local Suppliers
                bill_submitted_vendor = tracker_data.get('bill_submitted_vendor', 'No')
                if request_data.get('supplier_type') == 'Local':
                    bill_submitted_vendor = col5.selectbox("Bill Submitted by Vendor (Local Supplier)?", ["No", "Yes"], 
                                                           index=["No", "Yes"].index(bill_submitted_vendor) if bill_submitted_vendor in ["No", "Yes"] else 0,
                                                           disabled=not is_mn_selected)
                else:
                    bill_submitted_vendor = col5.text_input("Bill Submitted by Vendor (Foreign Supplier)", 
                                                           value=bill_submitted_vendor, disabled=not is_mn_selected)
                
                bill_tracking_id = col6.text_input("Bill Tracking ID", value=tracker_data.get('bill_tracking_id', ''), disabled=not is_mn_selected)
                
                col7, col8, col9 = st.columns(3)
                date_bill_acc_val = safe_date_input('date_bill_submit_acc')
                date_bill_acc = col7.date_input("Date of Bill Submit to Acc.", value=date_bill_acc_val, key="mn_bill_acc_date", disabled=not is_mn_selected)
                
                date_bill_ho_val = safe_date_input('date_bill_submit_ho')
                date_bill_ho = col8.date_input("Date of Bill Submit to HO", value=date_bill_ho_val, key="mn_bill_ho_date", disabled=not is_mn_selected)
                
                bill_paid = col9.selectbox("Bill Paid?", 
                                           options=['No', 'Yes'], 
                                           index=['No', 'Yes'].index(tracker_data.get('bill_paid', 'No')),
                                           key="bill_paid_select", disabled=not is_mn_selected)
                
                # Foreign Supplier Specific Field
                actual_lc_costing = tracker_data.get('actual_lc_costing', 0.0)
                if request_data.get('supplier_type') == 'Foreign':
                    actual_lc_costing = st.number_input("Actual LC Costing (Foreign Supplier)", min_value=0.0, format="%.2f", value=float(actual_lc_costing), disabled=not is_mn_selected)
                
                st.markdown("---")
            
            # --- SUBMIT BUTTON ---
            submitted = st.form_submit_button("Update LC/PO & Payment Data")
            
            if submitted:
                if not is_mn_selected:
                    st.error("Please select an MN Reference ID before submitting.")
                elif not st.session_state['show_mn_details']:
                    st.error("Please click 'Show Details' first to load the data for the selected MN.")
                else:
                    # Logic runs only if MN is selected and details were shown/updated
                    # Ensure date fields are formatted as strings for storage
                    # Check if date inputs are not None before calling strftime
                    lc_po_date_str = lc_po_date.strftime("%Y-%m-%d") if lc_po_date else None
                    eta_shipment_str = eta_shipment.strftime("%Y-%m-%d") if eta_shipment else None
                    date_of_delivery_str = date_of_delivery.strftime("%Y-%m-%d") if date_of_delivery else None
                    date_bill_acc_str = date_bill_acc.strftime("%Y-%m-%d") if date_bill_acc else None
                    date_bill_ho_str = date_bill_ho.strftime("%Y-%m-%d") if date_bill_ho else None
                    
                    # Update requests table status if PO number is entered and status is 'Finance Approved'
                    # 1. Update load_data to use named parameter :mn
                    status_df = load_data(
                        "SELECT status FROM requests WHERE mn_number = :mn", 
                        params={"mn": selected_mn}
                    )
                    current_mn_status = status_df.iloc[0]['status'] if not status_df.empty else None

                    if lc_po_nr and current_mn_status == 'Finance Approved':
                        # 2. Update using named parameters (already dictionary-based)
                        execute_query(
                            "UPDATE requests SET status = 'PO Issued' WHERE mn_number = :mn", 
                            {"mn": selected_mn}
                        )
                        log_event("MN_STATUS_CHANGE", f"MN {selected_mn} status changed to 'PO Issued' by LC/PO entry.")
                    
                    # UPSERT (Insert or Update) logic for PostgreSQL
                    query = """
                        INSERT INTO lc_po_tracker (
                            mn_number, lc_po_nr, lc_po_date, eta_shipment_delivery, delivery_completed, date_of_delivery, 
                            commercial_store_remarks, delay_days, bill_submitted_vendor, bill_tracking_id, 
                            date_bill_submit_acc, date_bill_submit_ho, bill_paid, actual_lc_costing
                        ) VALUES (
                            :mn, :po_nr, :po_date, :eta, :delivered, :delivery_date, 
                            :remarks, :delay, :bill_vendor, :bill_id, 
                            :bill_acc, :bill_ho, :paid, :costing
                        )
                        ON CONFLICT(mn_number) DO UPDATE SET
                            lc_po_nr=EXCLUDED.lc_po_nr, 
                            lc_po_date=EXCLUDED.lc_po_date, 
                            eta_shipment_delivery=EXCLUDED.eta_shipment_delivery, 
                            delivery_completed=EXCLUDED.delivery_completed, 
                            date_of_delivery=EXCLUDED.date_of_delivery, 
                            commercial_store_remarks=EXCLUDED.commercial_store_remarks, 
                            delay_days=EXCLUDED.delay_days, 
                            bill_submitted_vendor=EXCLUDED.bill_submitted_vendor, 
                            bill_tracking_id=EXCLUDED.bill_tracking_id, 
                            date_bill_submit_acc=EXCLUDED.date_bill_submit_acc, 
                            date_bill_submit_ho=EXCLUDED.date_bill_submit_ho, 
                            bill_paid=EXCLUDED.bill_paid, 
                            actual_lc_costing=EXCLUDED.actual_lc_costing
                    """
                    
                    # Parameters as a Dictionary
                    params = {
                        "mn": selected_mn,
                        "po_nr": lc_po_nr,
                        "po_date": lc_po_date_str,
                        "eta": eta_shipment_str,
                        "delivered": delivery_completed,
                        "delivery_date": date_of_delivery_str,
                        "remarks": commercial_remarks,
                        "delay": delay_days,
                        "bill_vendor": bill_submitted_vendor,
                        "bill_id": bill_tracking_id,
                        "bill_acc": date_bill_acc_str,
                        "bill_ho": date_bill_ho_str,
                        "paid": bill_paid,
                        "costing": actual_lc_costing
                    }
                    
                    execute_query(query, params)
                    
                    log_event("LC_PO_UPDATE", f"Updated LC/PO tracker for MN {selected_mn}. LC/PO: {lc_po_nr}.")
                    st.success(f"Successfully updated tracking data for MN **{selected_mn}**.")
                    st.session_state['show_mn_details'] = False # Hide details after update
                    st.rerun()                    

        st.markdown("---")
        # 3. Display Updated Tracking Table
        st.header("LC/PO Tracking Data")
        
        # Join requests and lc_po_tracker for a complete view
        tracker_display_df = load_data("""
            SELECT
                r.mn_number,
                r.fiscal_year,
                r.mn_particulars,
                r.cost_area,
                r.supplier_vendor,
                r.supplier_type,
                r.status,
                t.lc_po_nr,
                t.lc_po_date,
                t.eta_shipment_delivery,
                t.delivery_completed,
                t.date_of_delivery,
                t.delay_days,
                t.bill_tracking_id,
                t.bill_paid
            FROM requests r
            INNER JOIN lc_po_tracker t ON r.mn_number = t.mn_number
        """)
        
        if tracker_display_df.empty:
            st.info("No tracking entries have been created yet.")
        else:
            # Smart Filtering for the Display Table
            st.subheader("Filter Tracking Table")
            
            # CHANGED: Added supplier_type to the filtering options
            col_t1, col_t2, col_t3, col_t4 = st.columns(4)
            
            filter_po = col_t1.text_input("Filter by LC/PO Number")
            filter_supp_type = col_t2.multiselect("Filter by Supplier Type", tracker_display_df['supplier_type'].unique(), default=[])
            filter_delivery = col_t3.multiselect("Filter by Delivery Status", tracker_display_df['delivery_completed'].unique(), default=[])
            filter_paid = col_t4.multiselect("Filter by Bill Paid Status", tracker_display_df['bill_paid'].unique(), default=[])
            filter_year = st.multiselect("Filter by Fiscal Year (MN issue year)", sorted(tracker_display_df['fiscal_year'].dropna().astype(int).unique().tolist()), default=[])
            
            filtered_tracker = tracker_display_df.copy()
            if filter_po:
                filtered_tracker = filtered_tracker[filtered_tracker['lc_po_nr'].str.contains(filter_po, case=False, na=False)]
            if filter_supp_type:
                filtered_tracker = filtered_tracker[filtered_tracker['supplier_type'].isin(filter_supp_type)]
            if filter_delivery:
                filtered_tracker = filtered_tracker[filtered_tracker['delivery_completed'].isin(filter_delivery)]
            if filter_paid:
                filtered_tracker = filtered_tracker[filtered_tracker['bill_paid'].isin(filter_paid)]
            if filter_year:
                filtered_tracker = filtered_tracker[filtered_tracker['fiscal_year'].isin(filter_year)]
                
            st.dataframe(filtered_tracker, width='stretch')
            
            st.download_button(
                label="Download Tracking Data CSV",
                data=filtered_tracker.to_csv(index=False).encode('utf-8'),
                file_name='lc_po_tracker_data.csv',
                mime='text/csv',
                key='download_tracker_data'
            )


    # --- TAB 5: BUDGET SETUP & IMPORT ---
    elif page_name == "Budget Setup & Import":
        st.session_state['mn_submission_result'] = None
        st.session_state['mn_submission_status'] = None
        st.session_state['show_mn_details'] = False
        st.session_state['show_admin_edit'] = False
        st.session_state['edit_mn_id'] = None

        if st.session_state['role'] != 'administrator':
            st.error("🚫 Access Denied: Only Administrators can access Budget Setup.")
            st.stop()

        st.title(f"⚙️ Budget Configuration & Import – FY {fy}")
        st.info(f"All changes on this page apply to the **{fy}** budget. Change the year in the sidebar to work on another year.")
        
        st.header("1. Import Budget from File")
        st.markdown("**Expected Columns:** `Department`, `Cost Area`, `Total Budget`")
        
        uploaded_file = st.file_uploader("Upload Budget File (CSV or XLSX)", type=['csv', 'xlsx'])
        
        if uploaded_file is not None:
            try:
                if uploaded_file.name.endswith('.csv'):
                    budget_df = pd.read_csv(uploaded_file)
                else:
                    budget_df = pd.read_excel(uploaded_file, engine='openpyxl')
                    
                budget_df.columns = [col.strip().replace(' ', '_').replace('.', '_').lower() for col in budget_df.columns]
                required_cols = ['department', 'cost_area', 'total_budget']

                if not all(col in budget_df.columns for col in required_cols):
                    st.error(f"Error: Missing required columns: {', '.join([col for col in required_cols if col not in budget_df.columns])}.")
                else:
                    st.subheader("Preview of Data to Import:")
                    st.dataframe(budget_df[required_cols])
                    
                    if st.button("Confirm and Import/Update Budgets"):
                        rows_imported = 0
                        for index, row in budget_df.iterrows():
                            # 1. Update to PostgreSQL UPSERT syntax with named parameters (:key)
                            query = """
                                INSERT INTO budget_heads (fiscal_year, cost_area, department, total_budget) 
                                VALUES (:fy, :area, :dept, :total)
                                ON CONFLICT (fiscal_year, cost_area) 
                                DO UPDATE SET 
                                    department = EXCLUDED.department, 
                                    total_budget = EXCLUDED.total_budget
                            """
                            
                            # 2. Create the dictionary for the current row
                            params = {
                                "fy": fy,
                                "area": row['cost_area'],
                                "dept": row['department'],
                                "total": row['total_budget']
                            }
                            
                            # 3. Execute using the centralized helper function
                            execute_query(query, params)
                            rows_imported += 1
                        
                        log_event("BUDGET_IMPORT", f"Bulk imported/updated {rows_imported} budget heads for FY {fy}.")
                        calculate_status.clear()
                        st.success(f"Successfully imported/updated {rows_imported} budget heads.")
                        st.rerun()

            except Exception as e:
                st.error(f"An unexpected error occurred during file processing: {e}")
            st.markdown("---") # Adds a nice divider 
            
        # --- MANUAL ENTRY OPTION ---
        st.header("2. Manual Budget Entry")
        st.markdown("Use this form to add a new budget or quickly adjust an existing one.")
        
        # Manual Entry Form 
        with st.form("manual_budget_form"):
            col1, col2, col3 = st.columns(3)
            with col1:
                dept = st.text_input("Department (e.g., Production)")
            with col2:
                area = st.text_input("Cost Area Name (e.g., Line-1, Generator)")
            with col3:
                amount = st.number_input(f"Approved Budget {fy} (BDT)", min_value=0.0, format="%.2f")
            
            submit_budget = st.form_submit_button("Manually Add/Update Budget Head")
            if submit_budget:
                if dept and area and amount > 0:
                    try:
                        # 1. Update to PostgreSQL UPSERT syntax with named parameters
                        query = """
                            INSERT INTO budget_heads (fiscal_year, cost_area, department, total_budget) 
                            VALUES (:fy, :area, :dept, :amount)
                            ON CONFLICT (fiscal_year, cost_area) 
                            DO UPDATE SET 
                                department = EXCLUDED.department, 
                                total_budget = EXCLUDED.total_budget
                        """
                        
                        # 2. Use a dictionary for parameters
                        params = {
                            "fy": fy,
                            "area": area,
                            "dept": dept,
                            "amount": amount
                        }
                        
                        execute_query(query, params)
                        
                        # LOGGING MANUAL BUDGET UPDATE
                        log_event("BUDGET_UPDATE", f"Manually updated/added FY {fy} budget for {area} to {amount:,.2f} BDT.")
                        calculate_status.clear()
                        st.success(f"Added/Updated {area} with budget {amount:,.2f}")
                        st.rerun()
                        
                    except Exception as e:
                        # Generic exception handling for Supabase/Postgres
                        st.error(f"Database error: {e}")
                else:
                    st.warning("Please fill all manual entry fields.")            

        # Display current budget allocations
        st.subheader(f"Current Master Budget Data – {fy}")
        current_budget_df = load_data("SELECT * FROM budget_heads WHERE fiscal_year = :fy ORDER BY department, cost_area", {"fy": fy})
        st.dataframe(current_budget_df, width='stretch')
        
        # Download CSV option
        st.download_button(
            label="Download Budget Data CSV",
            data=current_budget_df.to_csv(index=False).encode('utf-8'),
            file_name=f'master_budget_data_{fy}.csv',
            mime='text/csv',
            key='download_budget_data'
        )

        # --- COPY BUDGET FROM ANOTHER YEAR ---
        st.markdown("---")
        st.header(f"3. Copy Budget Into {fy}")
        src_years = [y for y in get_available_years() if y != fy
                     and not load_data("SELECT 1 FROM budget_heads WHERE fiscal_year = :y LIMIT 1", {"y": y}).empty]
        if not src_years:
            st.info("No other year has a budget to copy from.")
        else:
            cc1, cc2 = st.columns(2)
            copy_from = cc1.selectbox("Copy from year", src_years, key="copy_from_year")
            uplift_pct = cc2.number_input("Adjust amounts by (%)", value=0.0, step=1.0, format="%.1f",
                                          help="e.g. 5 raises every budget by 5%, -10 lowers it by 10%")
            st.caption("Existing cost areas in this year are never overwritten; only missing ones are added.")
            if st.button(f"Copy {copy_from} budget into {fy}"):
                before = int(load_data("SELECT COUNT(*) AS c FROM budget_heads WHERE fiscal_year = :y", {"y": fy}).iloc[0]['c'])
                execute_query("""
                    INSERT INTO budget_heads (fiscal_year, department, cost_area, total_budget)
                    SELECT :new_fy, department, cost_area, total_budget * :mult
                    FROM budget_heads WHERE fiscal_year = :old_fy
                    ON CONFLICT (fiscal_year, cost_area) DO NOTHING
                """, {"new_fy": fy, "old_fy": copy_from, "mult": 1 + uplift_pct / 100.0})
                after = int(load_data("SELECT COUNT(*) AS c FROM budget_heads WHERE fiscal_year = :y", {"y": fy}).iloc[0]['c'])
                log_event("BUDGET_COPY", f"Copied {after - before} budget heads from {copy_from} to {fy} (adjustment {uplift_pct:+.1f}%).")
                calculate_status.clear()
                st.success(f"Copied {after - before} budget head(s) from {copy_from} into {fy}.")
                st.rerun()

        # --- CLEAR BUDGET DATA OPTION ---
        st.markdown("---")
        st.header(f"4. Danger Zone (Clear {fy} Budget)")
        st.markdown("Clears the budget allocations of the **selected fiscal year only**. Other years and all request history are untouched.")
        
        confirm_clear = st.checkbox(f"I understand this deletes the {fy} budget", key="confirm_clear_budget")
        if st.button(f"🔴 CLEAR {fy} BUDGET DATA", help="This action cannot be undone!", type="secondary", disabled=not confirm_clear):
            execute_query("DELETE FROM budget_heads WHERE fiscal_year = :fy", {"fy": fy})
            # LOGGING BUDGET CLEAR
            log_event("BUDGET_CLEAR", f"Cleared the {fy} budget from the budget_heads table.")
            calculate_status.clear()
            st.warning(f"🗑️ The {fy} budget has been cleared!")
            st.rerun()


    # --- TAB 6: USERS & ACCESS CONTROL ---
    elif page_name == "Users & Access Control":
        st.session_state['mn_submission_result'] = None
        st.session_state['mn_submission_status'] = None
        st.session_state['show_mn_details'] = False
        st.session_state['show_admin_edit'] = False
        st.session_state['edit_mn_id'] = None

        if st.session_state['role'] != 'administrator':
            st.error("🚫 Access Denied: Only Administrators can access User and Configuration settings.")
            st.stop()
            
        st.title("👥 User Creation & Access Management")
        
        # --- CONFIGURATION FORM ---
        st.header("1. Financial Configuration (Admin Only)")
        config_data = load_data("SELECT key, value FROM exchange_config")
        config_dict = config_data.set_index('key')['value'].to_dict()
        
        with st.form("financial_config_form"):
            st.subheader("Currency Exchange Rates (1 Unit = BDT)")
            col_rates = st.columns(5)
            # Fetch existing rates or use defaults
            usd = col_rates[0].number_input("USD Rate", value=config_dict.get('USD_rate', 110.00), min_value=0.01)
            eur = col_rates[1].number_input("EUR Rate", value=config_dict.get('EUR_rate', 120.00), min_value=0.01)
            gbp = col_rates[2].number_input("GBP Rate", value=config_dict.get('GBP_rate', 130.00), min_value=0.01)
            inr = col_rates[3].number_input("INR Rate", value=config_dict.get('INR_rate', 1.50), min_value=0.01)
            other = col_rates[4].number_input("Other Currency Rate", value=config_dict.get('OTHER_rate', 100.00), min_value=0.01)

            st.subheader("Customs Duty")
            # Customs Duty is in percentage (0.05 for 5%)
            duty = st.number_input("Customs Duty % (e.g., input 0.05 for 5%)", 
                                   value=config_dict.get('CustomsDuty_pct', 0.05), 
                                   min_value=0.00, 
                                   max_value=1.0,
                                   format="%.4f")
            
            if st.form_submit_button("Save Configuration"):
                updates = [
                    {'k': 'USD_rate', 'v': usd}, 
                    {'k': 'EUR_rate', 'v': eur}, 
                    {'k': 'GBP_rate', 'v': gbp}, 
                    {'k': 'INR_rate', 'v': inr}, 
                    {'k': 'OTHER_rate', 'v': other}, 
                    {'k': 'CustomsDuty_pct', 'v': duty}
                ]
                
                # 1. Update to PostgreSQL UPSERT syntax with named parameters (:k, :v)
                query = """
                    INSERT INTO exchange_config (key, value) 
                    VALUES (:k, :v)
                    ON CONFLICT (key) 
                    DO UPDATE SET value = EXCLUDED.value
                """
                
                # 2. Iterate through the dictionaries and use the centralized execute_query
                for params in updates:
                    execute_query(query, params)
                
                # LOGGING CONFIG UPDATE
                log_event("CONFIG_UPDATE", f"Updated Financial Config: Duty={duty:.2%}, Rates=USD:{usd}, EUR:{eur}, GBP:{gbp}, INR:{inr}, OTHER:{other}.")
                st.success("Financial configuration updated successfully!")
                st.rerun()

        st.markdown("---")
        st.header("1b. Landed Total Cost Formula (Admin Only)")
        st.caption("Defines how the Landed Total Cost (BDT) is calculated on New Request (MN) and when editing an MN. "
                   "Existing MN records keep their stored cost until they are edited.")
        _cur_formula = get_landed_formula()
        st.markdown("**Available variables**")
        st.dataframe(pd.DataFrame([{"Variable": k, "Meaning": v} for k, v in LANDED_VARS.items()]),
                     hide_index=True, width='stretch')
        formula_input = st.text_area("Formula", value=_cur_formula, height=90, key=f"landed_formula_{hashlib.md5(_cur_formula.encode()).hexdigest()[:8]}",
                                     help="Use the variables above with + - * / ** and brackets. min(), max(), abs() and round() are also allowed.")
        st.markdown("**Test the formula**")
        t_cols = st.columns(6)
        _tv = {
            "foreign_spare_cost": t_cols[0].number_input("foreign_spare_cost", value=1000.0, key="ft_fsc"),
            "freight_fca_charges": t_cols[1].number_input("freight_fca_charges", value=100.0, key="ft_ffc"),
            "customs_duty_pct": t_cols[2].number_input("customs_duty_pct", value=float(config_dict.get('CustomsDuty_pct', 0.05)), format="%.4f", key="ft_cd"),
            "exchange_rate": t_cols[3].number_input("exchange_rate", value=float(config_dict.get('USD_rate', 110.0)), key="ft_er"),
            "local_cost_wo_vat_ait": t_cols[4].number_input("local_cost_wo_vat_ait", value=5000.0, key="ft_lc"),
            "vat_ait": t_cols[5].number_input("vat_ait", value=750.0, key="ft_va"),
        }
        _formula_ok = False
        try:
            _test_result = eval_formula(formula_input, _tv)
            _formula_ok = True
            st.success(f"✅ Valid formula. Test result: **{_test_result:,.2f} BDT**")
        except Exception as e:
            st.error(f"❌ {e}")
        fb1, fb2, _ = st.columns([1, 1, 3])
        if fb1.button("💾 Save Formula", type="primary", disabled=not _formula_ok, key="btn_save_formula"):
            execute_query("""INSERT INTO app_settings (key, value) VALUES ('landed_cost_formula', :v)
                             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""", {"v": formula_input.strip()})
            log_event("CONFIG_UPDATE", f"Landed cost formula changed from [{_cur_formula}] to [{formula_input.strip()}].")
            st.success("Landed cost formula saved.")
            st.rerun()
        if fb2.button("↩️ Reset to default", key="btn_reset_formula"):
            execute_query("""INSERT INTO app_settings (key, value) VALUES ('landed_cost_formula', :v)
                             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""", {"v": DEFAULT_LANDED_FORMULA})
            log_event("CONFIG_UPDATE", "Landed cost formula reset to default.")
            st.rerun()

        st.markdown("---")
        st.header("2. Create New User")
        with st.form("new_user_form"):
            col1, col2 = st.columns(2)
            with col1:
                new_username = st.text_input("Username")
                new_password = st.text_input("Password", type='password')
            with col2:
                new_role = st.selectbox("Role", ["user", "super", "administrator"])
 
            if st.form_submit_button("Create User"):
                if new_username and new_password:
                    try:
                        hashed_pwd = make_hashes(new_password)
                        
                        # 1. Update to named parameters (:username, etc.)
                        query = "INSERT INTO users (username, password_hash, role) VALUES (:user, :pw, :role)"
                        
                        # 2. Pass parameters as a dictionary
                        params = {
                            "user": new_username,
                            "pw": hashed_pwd,
                            "role": new_role
                        }
                        
                        execute_query(query, params)
                        
                        # LOGGING USER CREATION
                        log_event("USER_CREATE", f"Created new user '{new_username}' with role '{new_role}'.")
                        st.success(f"User **{new_username}** created with role **{new_role}**.")
                        st.rerun() 
                        
                    except Exception as e:
                        # 3. Use a generic exception or check for 'UniqueViolation' 
                        # to replace sqlite3.IntegrityError
                        if "unique constraint" in str(e).lower() or "already exists" in str(e).lower():
                            st.error("Username already exists. Please choose a different name.")
                        else:
                            st.error(f"Database error: {e}")
                else:
                    st.warning("Username and Password cannot be empty.")
        
        st.subheader("3. Existing Users")
        users_df = load_data("SELECT id, username, role FROM users")
        st.dataframe(users_df, width='stretch')
        st.subheader("Manage Registered Users")
    
        # Load users from the database
        users_df = load_data("SELECT id, username, role FROM users ORDER BY username")
    
        if not users_df.empty:
            # Create a selection box to choose a user to delete
            # Exclude the currently logged-in admin to prevent self-deletion
            other_users = users_df[users_df['username'] != st.session_state['username']]
        
            if not other_users.empty:
                st.markdown("**Change a user's role**")
                _roles = ["user", "super", "administrator"]
                rc1, rc2, rc3 = st.columns([2, 2, 1])
                _ru = rc1.selectbox("User", other_users['username'].tolist(), key="role_chg_user")
                _cur_role = other_users[other_users['username'] == _ru]['role'].iloc[0]
                _nr = rc2.selectbox("New role", _roles, index=_roles.index(_cur_role) if _cur_role in _roles else 0,
                                    key=f"role_chg_new_{_ru}")
                rc3.write("")
                if rc3.button("Update Role", type="primary", disabled=(_nr == _cur_role), key="btn_role_chg"):
                    execute_query("UPDATE users SET role = :r WHERE username = :u", {"r": _nr, "u": _ru})
                    log_event("USER_ROLE_CHANGE", f"Role of '{_ru}' changed from '{_cur_role}' to '{_nr}'.")
                    st.success(f"'{_ru}' is now **{_nr}**. The change applies at the user's next login.")
                    st.rerun()
                st.caption("You cannot change your own role here, so there is always an administrator able to sign in.")
                st.markdown("---")
                user_to_delete = st.selectbox(
                    "Select User to Remove", 
                    options=other_users['username'].tolist(),
                    help="Warning: This action cannot be undone."
                )
                if st.button("❌ Delete Selected User", type="primary"):
                    # 1. Update SQL to use :username (PostgreSQL/SQLAlchemy style)
                    # 2. Pass the parameter as a dictionary
                    query = "DELETE FROM users WHERE username = :user"
                    params = {"user": user_to_delete}
                    
                    execute_query(query, params)
                
                    # Log the event
                    log_event("USER_DELETE", f"Admin deleted user: {user_to_delete}")
                
                    st.success(f"User '{user_to_delete}' has been permanently removed.")
                    st.rerun() # Refresh the page to update the user list
            else:
                st.info("No other users available to delete.")
            
            # Display the current user table for reference
            st.dataframe(users_df[['username', 'role']], width='stretch', hide_index=True)
        else:
            st.warning("No users found in the database.")
        
        # Download CSV option
        st.download_button(
            label="Download User List CSV",
            data=users_df.to_csv(index=False).encode('utf-8'),
            file_name='user_list.csv',
            mime='text/csv',
            key='download_users'
        )
    # --- VIEW DOCUMENTS PAGE LOGIC ---
    elif page_name == "View Documents":
        if st.session_state['role'] != 'administrator':
            st.error("🚫 Access Denied: Only Administrators can access stored documents.")
            st.stop()
        st.title("MN Document Viewer")

        # 1. Fetch records that have an attachment
        try:
            # We filter for paths that aren't empty
            docs_df = load_data("SELECT mn_number, pdf_file_path FROM requests WHERE pdf_file_path IS NOT NULL AND pdf_file_path != ''")
            
            if docs_df.empty:
                st.info("No documents found in the database. Please ensure you have uploaded a PDF during the MN Request process.")
            else:
                st.success(f"Found {len(docs_df)} documents.")
                mn_list = docs_df['mn_number'].tolist()
                selected_mn = st.selectbox("Select MN Number to View PDF", ["---"] + mn_list)
                
                if selected_mn != "---":
                    # Get the raw path from the database (e.g., "/mn_files/mn_attachments/file.pdf")
                    db_path = docs_df[docs_df['mn_number'] == selected_mn]['pdf_file_path'].iloc[0]
                    
                    # CLEAN THE PATH: Remove the bucket prefix so Supabase can find it
                    # This changes "/mn_files/mn_attachments/..." to "mn_attachments/..."
                    clean_path = db_path.replace("/mn_files/", "").lstrip("/")
                    
                    try:
                        # The file is fetched on the server and shown as page images: a browser frame pointing at the
                        # storage address is blocked on hosted deployments.
                        pdf_bytes = supabase.storage.from_("mn_files").download(clean_path)
                        render_pdf_inline(pdf_bytes)
                        st.download_button("📥 Download this PDF", data=pdf_bytes, mime="application/pdf",
                                           file_name=selected_mn.replace("/", "-") + ".pdf", key=f"docview_dl_{selected_mn}")
                        try:
                            _resp = supabase.storage.from_("mn_files").create_signed_url(clean_path, 300)
                            _url = _resp.get('signedURL') if isinstance(_resp, dict) else _resp
                            if _url:
                                st.markdown(f"[🔗 Open in a new tab]({_url})")
                        except Exception:
                            pass
                    except Exception as e:
                        st.error(f"Error retrieving file from Supabase Storage: {e}")
                        
                # --- DOWNLOAD STORED DOCUMENTS (administrator only) ---
                st.markdown("---")
                st.subheader("📦 Download Stored Documents")
                st.caption("Administrator only. Select one or more MN documents; several are downloaded together as one ZIP file.")
                _all = st.checkbox("Select all documents", key="docs_dl_all")
                dl_select = mn_list if _all else st.multiselect("Select MN document(s) to download", mn_list, key="docs_dl_select")
                _sig = hashlib.md5("|".join(dl_select).encode()).hexdigest()
                if st.button("Prepare download", disabled=not dl_select, key="docs_dl_prepare"):
                    files, failed = [], []
                    with st.spinner(f"Fetching {len(dl_select)} document(s)..."):
                        for mn in dl_select:
                            raw_path = docs_df[docs_df['mn_number'] == mn]['pdf_file_path'].iloc[0]
                            clean = raw_path.replace("/mn_files/", "").lstrip("/")
                            try:
                                files.append((mn.replace("/", "-") + ".pdf", supabase.storage.from_("mn_files").download(clean)))
                            except Exception as e:
                                failed.append(f"{mn} ({e})")
                    if files:
                        if len(files) == 1:
                            blob, fname, mime = files[0][1], files[0][0], "application/pdf"
                        else:
                            buf = io.BytesIO()
                            with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
                                for fname_, data_ in files:
                                    zf.writestr(fname_, data_)
                            blob, fname, mime = buf.getvalue(), f"mn_documents_{datetime.now():%Y%m%d_%H%M}.zip", "application/zip"
                        st.session_state['docs_dl_blob'] = {"sig": _sig, "blob": blob, "name": fname, "mime": mime, "n": len(files)}
                        log_event("DOCUMENT_DOWNLOAD", f"Downloaded {len(files)} MN document(s): " + ", ".join(dl_select[:20]))
                    st.session_state['docs_dl_failed'] = failed
                _prep = st.session_state.get('docs_dl_blob')
                if _prep and _prep['sig'] == _sig:
                    st.download_button(f"📥 Download {_prep['n']} document(s)", data=_prep['blob'], file_name=_prep['name'],
                                       mime=_prep['mime'], type="primary", key="docs_dl_button")
                for _f in st.session_state.get('docs_dl_failed', []) if (_prep and _prep['sig'] == _sig) else []:
                    st.warning(f"Could not fetch: {_f}")

        except Exception as e:
            st.error(f"Database Error: Could not fetch document list. Error: {e}")

    # --- TAB 7: EVENT LOG ---
    elif page_name == "Event Log":
        # Guard: Super & Admin can access
        if st.session_state['role'] not in ['administrator', 'super']:
            st.error("🚫 Access Denied.")
            st.stop()
        st.session_state['mn_submission_result'] = None
        st.session_state['mn_submission_status'] = None
        st.session_state['show_mn_details'] = False
        st.session_state['show_admin_edit'] = False
        st.session_state['edit_mn_id'] = None
            
        st.title("📜 Application Event Log (Admin Audit)")
        st.markdown("Displays critical actions performed by users and the system.")
        
        df_logs = get_event_logs()
        
        if df_logs.empty:
            st.info("No events have been logged yet.")
        else:
            # Reorder and rename columns for display
            df_logs = df_logs[['timestamp', 'username', 'action_type', 'description']]
            df_logs.rename(columns={
                'timestamp': 'Time',
                'username': 'User',
                'action_type': 'Action Type',
                'description': 'Details'
            }, inplace=True)
            
            st.dataframe(df_logs, width='stretch', hide_index=True)
            
            # Download CSV option
            st.download_button(
                label="Download Event Log CSV",
                data=df_logs.to_csv(index=False).encode('utf-8'),
                file_name='application_event_log.csv',
                mime='text/csv',
                key='download_event_log'
            )

            # --- CLEAR LOG (administrator only) ---
            if st.session_state['role'] == 'administrator':
                st.markdown("---")
                st.subheader("🧹 Clear Event Log")
                st.caption("Administrator only. Download the CSV above first if you need a copy - this cannot be undone. "
                           "One entry recording the clearing is kept.")
                _n_logs = len(df_logs)

                def _clear_log_cb(n):
                    execute_query("DELETE FROM event_log")
                    log_event("LOG_CLEARED", f"{n} event log entries were cleared.")
                    st.session_state['confirm_clear_log'] = False
                    st.toast("Event log cleared.")

                _confirm_log = st.checkbox("I understand this permanently deletes all event log entries", key="confirm_clear_log")
                st.button("🗑️ Clear Log", type="secondary", disabled=not _confirm_log, key="btn_clear_log",
                          on_click=_clear_log_cb, args=(_n_logs,))

    elif page_name == "Indent & Purchase Record":

        st.title("🛒 Indent & Purchase Management")
        if fy != CURRENT_YEAR:
            st.warning(f"📅 Fiscal year {fy} is selected in the sidebar, so new entries default to {fy} "
                       f"(current year is {CURRENT_YEAR}).")

        # --- SUMMARY OF FILTERED BILLS (top of page; budget and purchases of the selected fiscal year) ---
        _fund = get_indent_fund(fy)
        st.markdown("### 📊 Summary of Filtered Bills")
        st.caption(f"Fiscal year {fy}: budget head '{INDENT_AREA}' under {INDENT_DEPT}")
        if not _fund['has_head']:
            st.warning(f"No '{INDENT_AREA}' budget head under {INDENT_DEPT} exists for {fy}. "
                       f"Add it in Budget Setup & Import; indent bills cannot be generated until then.")
        st.markdown("""
            <style>
            .st-key-indent_summary [data-testid="stMetricValue"] { font-size: 1.4rem; }
            .st-key-indent_summary [data-testid="stMetricLabel"] p { font-size: 0.85rem; }
            </style>""", unsafe_allow_html=True)
        with st.container(key="indent_summary"):
            s1, s2, s3, s4 = st.columns(4)
            s1.metric(":material/account_balance_wallet: Total Indent Budget", f"{_fund['budget']:,.0f} BDT")
            s2.metric(":material/payments: Purchase by Cash", f"{_fund['cash']:,.0f} BDT")
            s3.metric(":material/receipt_long: Purchase by Cheque", f"{_fund['cheque']:,.0f} BDT")
            s4.metric(":material/savings: Remaining Indent Balance", f"{_fund['remaining']:,.0f} BDT")
        if _fund['other'] > 0:
            st.caption(f"The remaining balance also reflects {_fund['other']:,.0f} BDT of bills paid by other modes (bank transfer / credit).")
        st.markdown("---")

        # Initialize Session States for Billing
        if 'temp_bill_items' not in st.session_state:
            st.session_state['temp_bill_items'] = []

        # 1. Add Items to Indent Registry
        st.header("1. Add Items to Indent Registry")
        _ind_opts = get_available_years()
        indent_year = st.selectbox("Expenditure Year *", _ind_opts, index=_ind_opts.index(fy),
                                   key=f"indent_year_{fy}",
                                   help="Defaults to the year selected in the sidebar.")
        if indent_year != CURRENT_YEAR:
            st.warning(f"⚠️ Recording under {indent_year}, not the current year ({CURRENT_YEAR}).")
        with st.form("add_indent_registry_form", clear_on_submit=True):
            col1, col2, col3 = st.columns(3)
            with col1:
                reg_indent_no = st.text_input("Indent Number *")
                reg_date = st.date_input("Indent Date", value=date.today())
            with col2:
                reg_desc = st.text_input("Goods Description *")
                reg_unit = st.selectbox("Unit", ["Nos", "Sets", "Kg", "Ltr", "Mtr", "Pkt", "Roll", "Box"])
            with col3:
                reg_qty = st.number_input("Quantity *", min_value=0.0, step=1.0)
                reg_rate = st.number_input("Rate (Optional)", min_value=0.0, step=0.01)

            reg_needed_at = st.text_input("Needed At (where the item is required) *",
                                          placeholder="e.g. Boiler House, Packing Line 2, Workshop")
            submitted_indent = st.form_submit_button("Add to Indent Registry", type="primary")
            if submitted_indent and not (reg_indent_no and reg_desc and reg_qty > 0 and reg_needed_at.strip()):
                st.error("Indent Number, Goods Description, Quantity and Needed At are required.")
            elif submitted_indent:
                if reg_indent_no and reg_desc and reg_qty > 0:
                    # 1. Update SQL to use named placeholders
                    query = '''INSERT INTO standalone_indents 
                                   (indent_number, indent_date, item_description, quantity, unit, rate, total_amount, status, fiscal_year, needed_at) 
                                   VALUES (:no, :date, :desc, :qty, :unit, :rate, :total, :status, :fy, :needed)'''
                    
                    # 2. Map variables to a dictionary
                    params = {
                        "no": reg_indent_no,
                        "date": reg_date.strftime("%Y-%m-%d"),
                        "desc": reg_desc,
                        "qty": reg_qty,
                        "unit": reg_unit,
                        "rate": reg_rate,
                        "total": reg_qty * reg_rate,
                        "status": "Not Purchased",
                        "fy": indent_year,
                        "needed": reg_needed_at.strip()
                    }
                    
                    execute_query(query, params)
                    
                    st.success(f"Added item '{reg_desc}' to Indent {reg_indent_no}")
                    st.rerun()            

        # 4. Indent Registry Status
        st.header("4. Indent Registry Status")
        st.caption(f"Showing indents recorded under {fy}. Unpurchased indents from earlier years stay available for billing in section 3.")
        registry_df = load_data("SELECT indent_id, fiscal_year, indent_number, indent_date, item_description, needed_at, quantity, unit, rate, status FROM standalone_indents WHERE fiscal_year = :fy ORDER BY indent_id DESC", {"fy": fy})

        # --- Filters for the registry table ---
        rf1, rf2, rf3 = st.columns(3)
        use_date = rf1.checkbox("Filter by date", key=f"reg_use_date_{fy}")
        date_rng = None
        if use_date:
            date_rng = rf1.date_input("Indent date range", value=(date(fy, 1, 1), date(fy, 12, 31)),
                                      key=f"reg_date_rng_{fy}")
        sel_indents = rf2.multiselect("Filter by Indent Number",
                                      sorted(registry_df['indent_number'].dropna().astype(str).unique().tolist()),
                                      key=f"reg_f_no_{fy}")
        sel_status = rf3.multiselect("Filter by Purchase Status",
                                     sorted(registry_df['status'].dropna().astype(str).unique().tolist()),
                                     key=f"reg_f_status_{fy}")
        rf4, rf5 = st.columns(2)
        sel_needed = rf4.multiselect("Filter by Needed At",
                                     sorted(registry_df['needed_at'].dropna().astype(str).unique().tolist()),
                                     key=f"reg_f_needed_{fy}")
        item_q = rf5.text_input("Filter by Item (search in description)", key=f"reg_f_item_{fy}")

        reg_view = registry_df.copy()
        if use_date:
            if isinstance(date_rng, (list, tuple)) and len(date_rng) == 2:
                _d = pd.to_datetime(reg_view['indent_date'], errors='coerce')
                _start = pd.Timestamp(date_rng[0])
                _end = pd.Timestamp(date_rng[1]) + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)
                reg_view = reg_view[(_d >= _start) & (_d <= _end)]
            else:
                st.caption("Pick both a start and an end date to apply the date filter.")
        if sel_indents:
            reg_view = reg_view[reg_view['indent_number'].astype(str).isin(sel_indents)]
        if sel_status:
            reg_view = reg_view[reg_view['status'].astype(str).isin(sel_status)]
        if sel_needed:
            reg_view = reg_view[reg_view['needed_at'].astype(str).isin(sel_needed)]
        if item_q.strip():
            reg_view = reg_view[reg_view['item_description'].astype(str).str.contains(item_q.strip(), case=False, na=False, regex=False)]
        st.caption(f"Showing {len(reg_view)} of {len(registry_df)} item(s)")
        st.dataframe(reg_view, width='stretch', hide_index=True)

        # --- APPROVAL SHEET for indents not yet purchased / billed ---
        with st.expander("📝 Generate Approval Sheet (indents not yet purchased)", expanded=st.session_state.get('approval_expand', False)):
            pending_df = load_data("""
                SELECT indent_id, fiscal_year, indent_number, indent_date, item_description,
                       needed_at, quantity, unit, rate
                FROM standalone_indents
                WHERE status = 'Not Purchased'
                ORDER BY fiscal_year, indent_date, indent_number
            """)
            if pending_df.empty:
                st.info("No pending indents - everything has been purchased and billed.")
            else:
                pending_df['fiscal_year'] = pd.to_numeric(pending_df['fiscal_year'], errors='coerce').fillna(fy).astype(int)
                pending_df['label'] = pending_df['indent_number'].astype(str) + " (" + pending_df['fiscal_year'].astype(str) + ")"
                sel_labels = st.multiselect("Select indent(s) for the approval sheet",
                                            pending_df['label'].drop_duplicates().tolist(),
                                            key="approval_sheet_sel")
                if st.button("Generate Approval Sheet", disabled=not sel_labels, key="btn_approval_sheet"):
                    indent_approval_dialog(pending_df[pending_df['label'].isin(sel_labels)].drop(columns='label'), fy)

        st.markdown("---")

        # 3. Generate Bill from Indent Registry
        st.header("3. Generate Bill from Indent Registry")
        
        # 4.1 Select Multiple Indents from Registry
        # Fetch only 'Not Purchased' items to avoid double billing
        indent_list_query = "SELECT DISTINCT indent_number, indent_date FROM standalone_indents WHERE status = 'Not Purchased' ORDER BY indent_date DESC"
        indent_list_df = load_data(indent_list_query)
        
        if not indent_list_df.empty:
            selected_indents = st.multiselect("Select Indent Number(s)", indent_list_df['indent_number'].tolist())
            
            if selected_indents:
                # 1. Use a single named parameter :indents for the list
                items_query = """
                    SELECT indent_id, indent_number, item_description, quantity, unit, rate 
                    FROM standalone_indents 
                    WHERE indent_number IN :indents AND status = 'Not Purchased'
                """
                
                # 2. Define the parameter as a dictionary containing the list/tuple
                params = {"indents": tuple(selected_indents)}
                
                # 3. Use the centralized load_data function (which uses st.connection)
                available_items_df = load_data(items_query, params=params)

                if not available_items_df.empty:
                    st.write("Select specific items to include in this bill:")
                    
                    # Add selection column for checkbox
                    available_items_df.insert(0, "Select", True)
                    
                    # Use data_editor to allow checkbox selection and quantity/rate adjustments
                    edited_items_df = st.data_editor(
                        available_items_df,
                        column_config={
                            "Select": st.column_config.CheckboxColumn("Select", default=True),
                            "indent_id": None, # Hide ID from user
                            "indent_number": st.column_config.TextColumn("Indent No", disabled=True),
                            "item_description": "Item Name",
                            "quantity": st.column_config.NumberColumn("Qty", min_value=0.0),
                            "rate": st.column_config.NumberColumn("Rate", min_value=0.0),
                        },
                        disabled=["indent_number"],
                        hide_index=True,
                        key="multi_bill_editor"
                    )

                    # Filter for only selected items
                    selected_items_to_bill = edited_items_df[edited_items_df["Select"] == True].copy()
                    
                    if not selected_items_to_bill.empty:
                        # Calculate totals
                        selected_items_to_bill['amount'] = selected_items_to_bill['quantity'] * selected_items_to_bill['rate']
                        total_bill_val = selected_items_to_bill['amount'].sum()
                        total_bill_amt = float(total_bill_val)
                        st.info(f"Total Amount for Selected Items: {total_bill_amt:,.2f} BDT")
                        _bf = get_indent_fund(fy)
                        st.caption(f"Indent fund {fy}: available {_bf['remaining']:,.2f} BDT of {_bf['budget']:,.2f} BDT. "
                                   f"A bill cannot exceed the available balance of its Expenditure Year.")
                        
                        # 4.3 Bill Header Information Form
                        with st.form("multi_indent_bill_form"):
                            c1, c2, c3 = st.columns(3)
                            new_bill_no = c1.text_input("Bill No *")
                            new_bill_date = c2.date_input("Bill Date", value=date.today())
                            new_supplier = c3.text_input("Supplier Name *")
                            
                            c4, c5, c6 = st.columns(3)
                            _bill_opts = get_available_years()
                            new_bill_fy = c6.selectbox("Expenditure Year *", _bill_opts, index=_bill_opts.index(fy),
                                                       key=f"bill_year_{fy}")
                            new_grn = c4.text_input("GRN No (Optional)")
                            new_pay_mode = c5.selectbox("Payment Mode", ["Cash", "Bank Transfer", "Cheque", "Credit"])
                            new_remarks = st.text_area("Remarks")

                            submit_bill = st.form_submit_button("Generate & Save Bill")

                        if submit_bill:
                            _bill_fund = get_indent_fund(new_bill_fy)
                            if not new_bill_no or not new_supplier:
                                st.error("Bill No and Supplier Name are required.")
                            elif not _bill_fund['has_head']:
                                st.error(f"No '{INDENT_AREA}' budget head under {INDENT_DEPT} exists for {new_bill_fy}. "
                                         f"Set it up in Budget Setup & Import first.")
                            elif total_bill_amt > _bill_fund['remaining'] + 0.005:
                                st.error(f"Insufficient indent fund for {new_bill_fy}: bill is {total_bill_amt:,.2f} BDT but only "
                                         f"{_bill_fund['remaining']:,.2f} BDT remains of {_bill_fund['budget']:,.2f} BDT.")
                            else:
                                try:
                                    # Create a summary string of indents for the header
                                    indents_summary = ", ".join(selected_indents)
                                    
                                    # 1. Insert into indent_purchase_record (Header)
                                    header_query = """
                                        INSERT INTO indent_purchase_record 
                                        (bill_no, indent_no, grn_no, supplier, bill_date, payment_mode, total_bill_amount, remarks, fiscal_year)
                                        VALUES (:bill, :indents, :grn, :supp, :b_date, :pay_mode, :total, :rem, :fy)
                                    """
                                    header_params = {
                                        "bill": new_bill_no,
                                        "indents": indents_summary,
                                        "grn": new_grn,
                                        "supp": new_supplier,
                                        "b_date": str(new_bill_date),
                                        "pay_mode": new_pay_mode,
                                        "total": total_bill_amt,
                                        "rem": new_remarks,
                                        "fy": new_bill_fy
                                    }
                                    execute_query(header_query, header_params)
                                    
                                    # 2. Insert Line Items and Update Registry Status
                                    for _, row in selected_items_to_bill.iterrows():
                                        # Line Item Insert
                                        line_query = """
                                            INSERT INTO indent_goods_details 
                                            (bill_no, description, quantity, unit, rate, amount)
                                            VALUES (:bill, :desc, :qty, :unit, :rate, :amt)
                                        """
                                        line_params = {
                                            "bill": new_bill_no,
                                            "desc": row['item_description'],
                                            "qty": row['quantity'],
                                            "unit": row['unit'],
                                            "rate": row['rate'],
                                            "amt": row['amount']
                                        }
                                        execute_query(line_query, line_params)
                                        
                                        # Update Registry Status
                                        update_query = "UPDATE standalone_indents SET status = 'Purchased' WHERE indent_id = :id"
                                        execute_query(update_query, {"id": row['indent_id']})
                                    
                                    calculate_status.clear()
                                    log_event("INDENT_BILL", f"Indent bill {new_bill_no} ({total_bill_amt:,.2f} BDT) saved under FY {new_bill_fy}.")
                                    st.success(f"Bill {new_bill_no} successfully generated for Indents: {indents_summary}")
                                    st.rerun()

                                except Exception as e:
                                    # Postgres/SQLAlchemy error handling
                                    if "unique constraint" in str(e).lower() or "already exists" in str(e).lower():
                                        st.error("Error: This Bill No already exists.")
                                    else:
                                        st.error(f"Unexpected Error: {e}")
                    else:
                        st.warning("Please select at least one item from the table above to generate a bill.")
            else:
                st.info("Please select one or more Indent Numbers from the list.")
        else:
            st.warning("No pending (Not Purchased) indents found in the registry.")
        # C. Temporary Display Section
        if st.session_state['temp_bill_items']:
            st.subheader("📋 Temporary Display (Items to be Billed)")
            temp_df = pd.DataFrame(st.session_state['temp_bill_items'])
            st.table(temp_df[['desc', 'qty', 'unit', 'rate', 'amount']])
            total_val = temp_df['amount'].sum()
            st.metric("Calculated Bill Total", f"{total_val:,.2f} BDT")

        st.markdown("---")

        # 5. View Saved Bills
        st.header(f"5. View Saved Bills – {fy}")
        view_query = """
            SELECT r.bill_no, r.bill_date, r.supplier, r.total_bill_amount, 
                   d.description, d.quantity, d.unit, d.rate, d.amount as item_amount, 
                   r.indent_no, r.grn_no, r.payment_mode, r.remarks
            FROM indent_purchase_record r
            JOIN indent_goods_details d ON r.bill_no = d.bill_no
            WHERE r.fiscal_year = :fy
            ORDER BY r.bill_date DESC
        """
        bills_df = load_data(view_query, {"fy": fy})
        if not bills_df.empty:
            # Filters
            f1, f2, f3 = st.columns(3)
            with f1: search = st.text_input("Search Bill/Indent No")
            with f2: sel_sup = st.multiselect("Filter Supplier", bills_df['supplier'].unique())
            with f3: sel_pay = st.multiselect("Filter Payment Mode", bills_df['payment_mode'].unique())
            
            # Apply Filters
            filtered = bills_df.copy()
            if search: filtered = filtered[filtered['bill_no'].astype(str).str.contains(search) | filtered['indent_no'].astype(str).str.contains(search)]
            if sel_sup: filtered = filtered[filtered['supplier'].isin(sel_sup)]
            if sel_pay: filtered = filtered[filtered['payment_mode'].isin(sel_pay)]
            
            st.dataframe(filtered, width='stretch', hide_index=True)

        # --- FINISHED INDENTS REPORT (popup + PDF) ---
        st.markdown("---")
        st.subheader("🧾 Finished Indents Report")
        report_range = st.date_input("Select period (bill date)", value=(date(fy, 1, 1), date(fy, 12, 31)),
                                     key=f"indent_report_range_{fy}")
        if st.button("Generate Report", key="btn_finished_report"):
            if isinstance(report_range, (list, tuple)) and len(report_range) == 2:
                finished_indents_dialog(report_range[0], report_range[1])
            else:
                st.warning("Please pick both a start date and an end date.")

        # --- 6. MONTH-WISE INDENT SUMMARY ---
        st.markdown("---")
        st.header(f"6. Month-wise Indent Summary – {fy}")
        _ind = load_data("SELECT indent_number, indent_date, total_amount FROM standalone_indents WHERE fiscal_year = :fy", {"fy": fy})
        _bil = load_data("SELECT bill_date, payment_mode, total_bill_amount FROM indent_purchase_record WHERE fiscal_year = :fy", {"fy": fy})
        _ind['month'] = pd.to_datetime(_ind['indent_date'], errors='coerce').dt.month
        _ind['total_amount'] = pd.to_numeric(_ind['total_amount'], errors='coerce').fillna(0)
        _bil['month'] = pd.to_datetime(_bil['bill_date'], errors='coerce').dt.month
        _bil['total_bill_amount'] = pd.to_numeric(_bil['total_bill_amount'], errors='coerce').fillna(0)
        _mode = _bil['payment_mode'].astype(str).str.strip().str.lower()
        _names = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
        _rows = []
        for m in range(1, 13):
            im = _ind[_ind['month'] == m]
            bm = _bil[_bil['month'] == m]
            mm = _mode[_bil['month'] == m]
            _rows.append({
                "Month": _names[m - 1],
                "Indents Raised": im['indent_number'].nunique(),
                "Items": len(im),
                "Indent Value (Est.)": im['total_amount'].sum(),
                "Bills": len(bm),
                "Cash": bm.loc[mm == 'cash', 'total_bill_amount'].sum(),
                "Cheque": bm.loc[mm == 'cheque', 'total_bill_amount'].sum(),
                "Other": bm.loc[~mm.isin(['cash', 'cheque']), 'total_bill_amount'].sum(),
                "Total Purchase": bm['total_bill_amount'].sum(),
            })
        month_df = pd.DataFrame(_rows)
        if month_df[['Indents Raised', 'Bills']].sum().sum() == 0:
            st.info(f"No indent activity recorded for {fy} yet.")
        else:
            total_row = {"Month": "TOTAL", "Indents Raised": month_df['Indents Raised'].sum()}
            for c in ["Items", "Indent Value (Est.)", "Bills", "Cash", "Cheque", "Other", "Total Purchase"]:
                total_row[c] = month_df[c].sum()
            show_df = pd.concat([month_df, pd.DataFrame([total_row])], ignore_index=True)
            money = ["Indent Value (Est.)", "Cash", "Cheque", "Other", "Total Purchase"]
            st.dataframe(show_df.style.format({c: "{:,.2f}" for c in money}), hide_index=True, width='stretch')
            st.markdown("**Tick the variables to plot (y-axis):**")
            _amount_vars = ["Indent Value (Est.)", "Cash", "Cheque", "Other", "Total Purchase"]
            _count_vars = ["Indents Raised", "Items", "Bills"]
            _default_on = {"Indent Value (Est.)", "Total Purchase"}
            _ck = st.columns(4)
            _chosen = [v for i, v in enumerate(_amount_vars + _count_vars)
                       if _ck[i % 4].checkbox(v, value=v in _default_on, key=f"mws_chk_{fy}_{v}")]
            if not _chosen:
                st.info("Tick at least one variable to draw the chart.")
            else:
                import plotly.graph_objects as go
                from plotly.subplots import make_subplots
                _pal = px.colors.qualitative.Safe
                fig_m = make_subplots(specs=[[{"secondary_y": True}]])
                for _i, _v in enumerate(_chosen):
                    if _v in _amount_vars:
                        fig_m.add_trace(go.Bar(x=_names, y=month_df[_v], name=_v, marker_color=_pal[_i % len(_pal)]), secondary_y=False)
                    else:
                        fig_m.add_trace(go.Scatter(x=_names, y=month_df[_v], name=f"{_v} (count)", mode="lines+markers",
                                                   marker_color=_pal[_i % len(_pal)]), secondary_y=True)
                _has_amt = any(v in _amount_vars for v in _chosen)
                _has_cnt = any(v in _count_vars for v in _chosen)
                fig_m.update_layout(barmode="group", height=400, margin=dict(t=30),
                                    legend=dict(orientation="h", y=-0.2))
                fig_m.update_yaxes(title_text="Amount (BDT)", secondary_y=False, visible=_has_amt)
                fig_m.update_yaxes(title_text="Count", secondary_y=True, showgrid=False, visible=_has_cnt)
                st.plotly_chart(fig_m, use_container_width=True)

    # --- jump to the section chosen on the Home page ---
    _sec = st.session_state.pop('nav_section', None)
    if _sec:
        _scroll_html = """<html><body><script>
            const target = __T__;
            setTimeout(() => {
                const heads = window.parent.document.querySelectorAll('h1,h2,h3,h4');
                for (const h of heads) {
                    if (h.innerText.toLowerCase().includes(target)) { h.scrollIntoView({behavior: 'smooth', block: 'start'}); break; }
                }
            }, 400);
        </script></body></html>""".replace("__T__", json.dumps(_sec.lower()))
        _render_html(_scroll_html, 1)
