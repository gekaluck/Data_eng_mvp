# Market coin artwork

The Market UI serves these SVGs locally. Each filename is an explicit choice in
`market-data.js` keyed by Gold coin ID. The browser never builds paths from tickers.

- [BGD Labs web3-icons](https://github.com/bgd-labs/web3-icons/tree/fd03ac0b5aaaeb9d0e6b85958e56eaaf9613db22/src/assets)
  supplies the full versions of stETH, wstETH, weETH, WETH and USDS.
  See [LICENSE-bgd.txt](LICENSE-bgd.txt).
- [Web3 Icons](https://github.com/0xa3k5/web3icons/tree/fa69d7cacf4c819f988523b3190c255c422acbb5)
  supplies the rest from `@web3icons/core` 4.0.62. SOL and WBTC use branded
  artwork and DOGE uses mono. HYPE and CC use the HyperEVM and Canton network
  icons. The remaining files use token icons with backgrounds.
  See [LICENSE-web3icons.txt](LICENSE-web3icons.txt).

Use a static SVG with no external references. Keep the source and license here
when adding artwork. The monogram handles missing artwork and new listings.
