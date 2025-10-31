import ast

class FunctionExtractor(ast.NodeVisitor):
    def __init__(self):
        self.functions = []

    def visit_FunctionDef(self, node):
        self.functions.append(node.name)
        self.generic_visit(node)

file_path = "./ShoonyaApi-py-master/Shoonya/Strategy TV- Long-Short/Main-LongShort.py"
def extract_functions_from_file(file_path):
    with open(file_path, 'r') as file:
        file_content = file.read()
    tree = ast.parse(file_content)
    extractor = FunctionExtractor()
    extractor.visit(tree)
    return extractor.functions

# NEW CODE TO WRITE TO FILE
function_names = extract_functions_from_file(file_path = "./ShoonyaApi-py-master/Shoonya/Strategy TV- Long-Short/Main-LongShort.py")
with open("output.txt", "w") as output_file:
    for name in function_names:
        output_file.write(name + "\n")
