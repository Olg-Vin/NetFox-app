// Одна конфигурация на оба режима (--mode development|production) вместо
// common/dev/prod-слияния: отличий мало, и они видны в одном месте.
// Транспиляция — swc (быстро, без проверки типов), типы проверяет
// ForkTsChecker в отдельном процессе. Компромисс: tsc не блокирует
// пересборку в dev, ошибки типов приходят на секунду позже (TRADEOFFS F-2).
const path = require('path');
const HtmlWebpackPlugin = require('html-webpack-plugin');
const ForkTsChecker = require('fork-ts-checker-webpack-plugin');

module.exports = (_env, argv) => {
  const prod = argv.mode === 'production';
  const plugins = [
    new HtmlWebpackPlugin({ template: 'public/index.html', favicon: 'public/favicon.svg' }),
    new ForkTsChecker({ async: !prod }),
  ];
  if (process.env.ANALYZE) {
    const { BundleAnalyzerPlugin } = require('webpack-bundle-analyzer');
    plugins.push(new BundleAnalyzerPlugin({ analyzerMode: 'static', openAnalyzer: false }));
  }
  return {
    entry: './src/main.tsx',
    output: {
      path: path.resolve(__dirname, 'dist'),
      filename: prod ? 'assets/[name].[contenthash:8].js' : 'assets/[name].js',
      chunkFilename: prod ? 'assets/[name].[contenthash:8].js' : 'assets/[name].js',
      publicPath: '/',
      clean: true,
    },
    resolve: { extensions: ['.tsx', '.ts', '.js'], alias: { '@': path.resolve(__dirname, 'src') } },
    module: {
      rules: [{ test: /\.tsx?$/, exclude: /node_modules/, use: 'swc-loader' }],
    },
    devtool: prod ? 'source-map' : 'eval-cheap-module-source-map',
    optimization: {
      splitChunks: {
        chunks: 'all',
        cacheGroups: {
          react: { test: /[\\/]node_modules[\\/](react|react-dom|react-router|react-router-dom|scheduler)[\\/]/, name: 'react', priority: 20 },
          ui: { test: /[\\/]node_modules[\\/](@chakra-ui|@emotion|framer-motion)[\\/]/, name: 'ui', priority: 10 },
        },
      },
      runtimeChunk: 'single',
    },
    performance: { hints: prod ? 'warning' : false, maxAssetSize: 450000, maxEntrypointSize: 900000 },
    plugins,
    devServer: {
      port: 3000,
      historyApiFallback: true,
      proxy: [{ context: ['/api'], target: process.env.API || 'http://localhost:8090' }],
    },
  };
};
