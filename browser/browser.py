from pyspark.sql.functions import udf
from pyspark.sql.types import StringType, StructType, StructField
from user_agents import parse


def parse_browser(ua: str) -> str:
    """Parse browser family name from user agent string."""
    try:
        if not ua:
            return "Unknown"
        user_agent = parse(ua)
        return user_agent.browser.family if user_agent.browser.family else "Other"
    except Exception:
        return "Unknown"


def parse_os(ua: str) -> str:
    """Parse OS family name from user agent string."""
    try:
        if not ua:
            return "Unknown"
        user_agent = parse(ua)
        return user_agent.os.family if user_agent.os.family else "Other"
    except Exception:
        return "Unknown"


# UDFs
parse_browser_udf = udf(parse_browser, returnType=StringType())
parse_os_udf = udf(parse_os, returnType=StringType())
