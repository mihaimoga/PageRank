# PageRank

__PageRank__ (PR) is an algorithm used by Google Search to rank websites in their search engine results. PageRank was named after Larry Page, one of the founders of Google. PageRank is a way of measuring the importance of website pages. According to Google:

> __PageRank__ works by counting the number and quality of links to a page to determine a rough estimate of how important the website is. The underlying assumption is that more important websites are likely to receive more links from other websites.

It is not the only algorithm used by Google to order search engine results, but it is the first algorithm that was used by the company, and it is the best-known.  
The above centrality measure is not implemented for multi-graphs.

The __PageRank__ algorithm outputs a probability distribution used to represent the likelihood that a person randomly clicking on links will arrive at any particular page. PageRank can be calculated for collections of documents of any size. It is assumed in several research papers that the distribution is evenly divided among all documents in the collection at the beginning of the computational process. The __PageRank__ computations require several passes, called “iterations”, through the collection to adjust approximate PageRank values to more closely reflect the theoretical true value.

Assume a small universe of four web pages: A, B, C, and D. Links from a page to itself, or multiple outbound links from one single page to another single page, are ignored. PageRank is initialized to the same value for all pages. In the original form of PageRank, the sum of PageRank over all pages was the total number of pages on the web at that time, so each page in this example would have an initial value of 1. However, later versions of PageRank, and the remainder of this section, assume a probability distribution between 0 and 1. Hence the initial value for each page in this example is 0.25.  
The PageRank transferred from a given page to the targets of its outbound links upon the next iteration is divided equally among all outbound links.  
If the only links in the system were from pages B, C, and D to A, each link would transfer 0.25 PageRank to A upon the next iteration, for a total of 0.75.  
![PR(A) = PR(B) + PR(C) + PR(D).\,  ](https://www.geeksforgeeks.org/wp-content/ql-cache/quicklatex.com-c26c2058667a4a6a5685135d6b188b33_l3.svg "Rendered by QuickLaTeX.com")  
Suppose instead that page B had a link to pages C and A, page C had a link to page A, and page D had links to all three pages. Thus, upon the first iteration, page B would transfer half of its existing value, or 0.125, to page A and the other half, or 0.125, to page C. Page C would transfer all of its existing value, 0.25, to the only page it links to, A. Since D had three outbound links, it would transfer one-third of its existing value, or approximately 0.083, to A. At the completion of this iteration, page A will have a PageRank of approximately 0.458.  
![PR(A)={\frac {PR(B)}{2}}+{\frac {PR(C)}{1}}+{\frac {PR(D)}{3}}.\,  ](https://www.geeksforgeeks.org/wp-content/ql-cache/quicklatex.com-c23056645803cac80848688f3e294d5c_l3.svg "Rendered by QuickLaTeX.com")  
In other words, the PageRank conferred by an outbound link is equal to the document’s own PageRank score divided by the number of outbound links L( ).  
![PR(A)={\frac {PR(B)}{L(B)}}+{\frac {PR(C)}{L(C)}}+{\frac {PR(D)}{L(D)}}.\,  ](https://www.geeksforgeeks.org/wp-content/ql-cache/quicklatex.com-10ae02f1b687c5e9b3fc43ffa88cf43b_l3.svg "Rendered by QuickLaTeX.com")In the general case, the PageRank value for any page u can be expressed as:  
![PR(u) = \sum_{v \in B_u} \frac{PR(v)}{L(v)}  ](https://www.geeksforgeeks.org/wp-content/ql-cache/quicklatex.com-3c59f87e9d30aef0acd44d91ceb536ca_l3.svg "Rendered by QuickLaTeX.com"),  
i.e. the PageRank value for a page u is dependent on the PageRank values for each page v contained in the set Bu (the set containing all pages linking to page u), divided by the number L(v) of links from page v. The algorithm involves a damping factor for the calculation of the PageRank. It is like the income tax which the govt extracts from one despite paying him itself.


## The damping factor

With the damping factor `d` (typically 0.85) and `N` pages in the collection, the full formula is:

```
PR(u) = (1 - d) / N + d * sum( PR(v) / L(v) )   for every page v linking to u
```

It models a "random surfer" who follows a link on the current page with probability `d`, and otherwise (probability `1 - d`) jumps to a random page. This keeps the surfer from getting trapped in loops and guarantees the iteration converges. Pages with no outbound links ("dangling nodes") are treated as linking to every page, so their rank is spread evenly. The computation repeats until the total change between two iterations falls below a tolerance, or a maximum number of iterations is reached.

## About this project

`PageRank.py` is a small web search engine built around the PageRank algorithm. It:

1. Creates the required MySQL tables (`create_database`).
2. Crawls the web starting from `https://en.wikipedia.org/`, using a URL frontier stored in MySQL.
3. Stores page titles, text, keywords (tokenized with `gensim`) and the links between pages.
4. Every 10 crawled pages, runs `text_mining()` and computes PageRank over the link graph using a `networkx`-based `pagerank()` function (default damping factor `alpha=0.85`, `max_iter=100`, `tol=1e-6`).

### How it works

- **URL frontier**: the `url` table holds every discovered address with a `visited` flag, a `score` and its computed `pagerank`. Each loop iteration takes an unvisited URL, downloads it and marks it visited. The crawl stops when no unvisited URL is left.
- **Parsing**: `BeautifulSoup` extracts the page title, plain text and outbound links. Relative links are resolved with `urljoin`; each discovered link is added to the frontier and recorded in `hyperlink`.
- **Keywords**: page text is tokenized with `gensim` and word counts are stored per page in `occurrence`.
- **Ranking**: every 10 crawled pages, `pagerank()` (a power-iteration implementation on a `networkx` directed graph) updates `url.pagerank`, and `text_mining()` updates `occurrence.pagerank`, a per-keyword relevance value computed by a SQL function stored in the database.
- **Resilience**: database operations retry after a 30 second pause when the connection is lost.

### Database schema

| Table | Purpose |
|-------|---------|
| `url` | Discovered addresses, visited flag, score and PageRank |
| `webpage` | Title and text content of each crawled URL |
| `keyword` | Unique keywords found in the crawled text |
| `hyperlink` | Directed edges (`from_page`, `to_page`) with a link counter |
| `occurrence` | Keyword counts per page, plus the keyword-specific rank |

`create_database()` drops and recreates these tables, so running the script erases previously collected data.

### Limitations

- Single-threaded crawler; it does not honor `robots.txt` or apply rate limits. Be considerate of the sites you crawl.
- Multi-graphs are not supported; repeated links between two pages are collapsed into one edge with a counter.
- Intended for learning and experimentation, not large-scale indexing.

### Requirements

- Python 3
- A reachable MySQL server
- `pip install mysql-connector-python beautifulsoup4 gensim networkx`

### Configuration

Set the MySQL connection constants (`HOSTNAME`, `DATABASE`, `USERNAME`, `PASSWORD`) at the top of `PageRank.py` to your own server. Do not commit real credentials.

### Usage

```
python PageRank.py
```

The script creates the database tables and then crawls indefinitely until the frontier is empty.

## Roadmap

- [ ] Move database credentials to environment variables or a config file
- [ ] Respect `robots.txt` and add configurable crawl delays
- [ ] Make `create_database()` non-destructive (only create missing tables)
- [ ] Add a search interface (CLI or web) that queries keywords and orders results by PageRank
- [ ] Restrict crawling to configurable domains and URL patterns
- [ ] Add concurrent crawling with multiple workers
- [ ] Recompute PageRank incrementally instead of over the full graph
- [ ] Add `requirements.txt` and automated tests
- [ ] Refactor repeated connection/retry code into a shared helper
