declare module "virtual:hook-docs" {
  export const version: string;
  export const articles: {
    path: string;
    title: string;
    html: string;
    toc: {id: string; title: string}[];
  }[];
}
