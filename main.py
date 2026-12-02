import asyncio
import sys

from crawl import crawl_site_async
from json_report import write_json_report


async def main():
    try:
        if len(sys.argv) < 4:
            print("It needs: the website, how many concurrent processes, max amount of pages.")
            sys.exit(1)
        elif len(sys.argv) > 4:
            print("too many arguments provided")
            sys.exit(1)
        else:
            try:
                concurrency = int(sys.argv[2])
                max_pages = int(sys.argv[3])
            except ValueError:
                print("Number of concurrency or max pages must be a whole number")
                sys.exit(1)
            if concurrency <= 0 or max_pages <= 0:
                print("Number arguments must be above 0")
                sys.exit(1)
            print(f"starting crawl of: {sys.argv[1]}")
            cp = await crawl_site_async(sys.argv[1], concurrency, max_pages)
            print(len(cp))
            write_json_report(cp)




    except Exception as error:
        print(f"Error: {error}")


if __name__ == "__main__":
    asyncio.run(main())
