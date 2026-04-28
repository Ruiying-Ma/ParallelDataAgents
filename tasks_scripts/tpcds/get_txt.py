import fitz

# get text of pdf
pdf_path = "/home/ruiying/ParallelAgents/tasks_scripts/tpcds/queries_description.pdf"
doc = fitz.open(pdf_path)
text_str = ""
for page in doc:
    text = page.get_text()
    text_str += text

with open("/home/ruiying/ParallelAgents/tasks_scripts/tpcds/queries_description.txt", "w") as f:
    f.write(text_str)

