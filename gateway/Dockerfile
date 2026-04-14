FROM node:18-alpine
WORKDIR /app

RUN npm install -g nodemon
COPY package.json .
RUN npm install

CMD ["nodemon", "--legacy-watch", "index.js"]